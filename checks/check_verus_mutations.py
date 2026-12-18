#!/usr/bin/env python3
"""Proof-level negative controls. Mutate copies, never the checked-in model.
A parser/type error is NOT a passing mutation test. Require a Verus proof error.
"""
import os
import pathlib
import re
import shutil
import subprocess
import tempfile

ROOT=pathlib.Path(__file__).resolve().parents[1]
OUT=ROOT/"evidence"/"verus-mutations"
VERUS=os.environ.get("VERUS_BIN","verus")
CASES=[
    ("lower_decision_threshold","weak_mvc.rs",
     "if count(r, 0) >= q(n) { Some(0) }\n    else if count(r, 1) >= q(n) { Some(1) } else { None }",
     "if count(r, 0) >= q(n)-1 { Some(0) }\n    else if count(r, 1) >= q(n)-1 { Some(1) } else { None }"),
    ("forged_received_value","weak_mvc.rs",
     "==> received[i] == sent[i]",
     "==> sent[i].is_some()"),
    ("ignore_nonunknown_vote","weak_mvc.rs",
     "if count(r, 0) > 0 { 0 }\n    else if count(r, 1) > 0 { 1 }\n    else if coin { 1 } else { 0 }",
     "if coin { 1 } else { 0 }"),
    ("unjustified_vote","operational.rs",
     "&& quorum(b.state_seen[i],a.states,n)\n            && b.votes[i]==Some(vote_rule(b.state_seen[i],n))",
     "&& quorum(b.state_seen[i],a.states,n)\n            && true"),
    ("unjustified_return","operational.rs",
     "return_ok(a,r)\n        && (forall",
     "true\n        && (forall"),
    ("overwrite_sent_vote","operational.rs",
     "&& sub(a.states,b.states) && sub(a.votes,b.votes) && sub(a.decisions,b.decisions)",
     "&& sub(a.states,b.states) && sub(a.decisions,b.decisions)"),
    ("drop_self_vote","value_carrying.rs",
     "quorum(p.vote_seen[i],p.votes,n),p.vote_seen[i][i]==p.votes[i],",
     "quorum(p.vote_seen[i],p.votes,n),"),
    ("fabricated_initial_payload","value_carrying.rs",
     "==> count(h.binary.proposal_seen[i],h.payload[0].states[i].unwrap())>=q(h.binary.n)",
     "==> true"),
    ("executable_premature_decision","rules.rs",
     "if count==q { Resolution::Decide(v) } else { Resolution::Advance(v) }",
     "Resolution::Decide(v)"),
    ("executable_ignore_conflict","rules.rs",
     "if !same_value(previous,value) {",
     "if false {"),
    ("duplicate_receipt_increments_count","sender_row.rs",
     "return Record::Occupied(value);",
     "self.filled+=1; return Record::Occupied(value);"),
    ("overfill_quorum","sender_row.rs",
     "if self.filled==self.q {",
     "if false {"),
    ("discard_candidate_on_unknown","rules.rs",
     "StateResolution::Vote { vote:Vote::Unknown,candidate }",
     "StateResolution::Vote { vote:Vote::Unknown,candidate:None }"),
    ("kv_wrong_written_value","kv.rs","self.cells[i]=Cell{key:k,value:v};","self.cells[i]=Cell{key:k,value:None};"),
    ("kv_repeat_execution","kv.rs","if let Some(r)=self.completed(req) {return r;}","let _=self.completed(req);"),
    ("ledger_out_of_order","ledger.rs","if slot!=self.log.len() as u64 {return Commit::WrongSlot;}","if false {return Commit::WrongSlot;}"),
    ("wrong_request_tag","ledger.rs","Operation::Get{key}=>(0u8,key,0u64),","Operation::Get{key}=>(1u8,key,0u64),"),
    ("scalar_decode_accept_noncanonical_get","ledger.rs",
     "0 if value==0=>Operation::Get{key},","0=>Operation::Get{key},"),
    ("scalar_decode_wrong_request_id","ledger.rs",
     "Some(Request{id:RequestId{client,sequence},operation:op})",
     "Some(Request{id:RequestId{client,sequence:0},operation:op})"),
    ("ignore_batch_tail","rules.rs","&& tail_eq(&self.tail,&other.tail)","&& true"),
    ("ignore_binary_batch","rules.rs","(Some(x),Some(y))=>x.exact_eq(y),","(Some(_),Some(_))=>true,"),
    ("ignore_last_batch_entry","rules.rs","while i<left.len()","while i<left.len().saturating_sub(1)"),
    ("reverse_batch_execution","batch_apply.rs","let request=requests[i];","let request=requests[requests.len()-1-i];"),
    ("discard_batch_tail_at_singleton_ledger","ledger.rs","if !c.tail.as_slice().is_empty() || c.tail.binary().is_some() {return None;}","if false {return None;}"),
    ("application_skip_slot","batch_apply.rs","if slot!=self.next || slot==u64::MAX {return None;}","if slot==u64::MAX {return None;}"),
    ("application_advance_twice","batch_apply.rs","self.next+=1;","self.next+=2;"),
    ("decided_log_skip_slot","decided_log.rs","if slot!=self.entries.len() as u64 {return false;}","if false {return false;}"),
    ("pipeline_wrong_partition","pipeline.rs","((sequence % lanes as u64 + proxy as u64 % lanes as u64) % lanes as u64) as u16","(sequence % lanes as u64) as u16"),
    ("pipeline_skip_gap","pipeline.rs","        None\n    }\n}","        self.next+=1; None\n    }\n}"),
    ("pipeline_advance_twice","pipeline.rs","self.next+=1;","self.next+=2;"),
    ("pipeline_remove_bound","pipeline.rs","if slot==u64::MAX || slot-self.next>=self.cells.len() as u64 {return Offer::Outside;}","if slot==u64::MAX {return Offer::Outside;}"),
    ("dedup_wrong_index","kv.rs","self.index.insert(key,pos)","self.index.insert(key,0)"),
    ("dedup_missing_index","kv.rs","let _previous=self.index.insert(key,pos);","let _previous:Option<usize>=None;"),
    ("dedup_key_alias","kv.rs","id.client as u128 * 18446744073709551616u128 + id.sequence as u128","id.sequence as u128"),
    ("sparse_discard_far_future","sparse_decisions.rs","if slot>=self.capacity {return Learn::Outside;}","if slot>=self.capacity || slot>2 {return Learn::Outside;}"),
    ("sparse_accept_conflict","sparse_decisions.rs","return Learn::Conflict;","return Learn::Duplicate;"),
    ("sparse_remove_wrong_slot","sparse_decisions.rs","let r=self.entries.remove(&slot);","let r=self.entries.remove(&0u64);"),
    ("sparse_allow_limit","sparse_decisions.rs",
     "if slot>=self.capacity {return Learn::Outside;}",
     "if slot>self.capacity {return Learn::Outside;}"),
    ("sparse_overwrite_despite_conflict","sparse_decisions.rs",
     "return Learn::Conflict;",
     "let _old=self.entries.insert(slot,value); return Learn::Conflict;"),
    ("sparse_lose_removed_value","sparse_decisions.rs",
     "let r=self.entries.remove(&slot);",
     "let _removed=self.entries.remove(&slot); let r:Option<Value>=None;"),
    ("payload_ignore_limit","payload.rs",
     "if bytes.len() > limit { return None; }",
     "if false { return None; }"),
    ("payload_ignore_content","payload.rs",
     "if self.bytes[i] != other.bytes[i] { return false; }",
     "if false { return false; }"),
    ("payload_ignore_length","payload.rs",
     "if self.bytes.len() != other.bytes.len() { return false; }",
     "if false { return false; }"),
    ("payload_ignore_additional_bytes","payload.rs",
     "additional <= limit - used",
     "additional <= limit"),
    ("payload_allow_empty_frame","payload.rs",
     "length != 0 && length <= limit",
     "length <= limit"),
    ("sender_row_wrong_initial_owner","sender_row.rs",
     "entries[own]=Some(value);",
     "entries[0]=Some(value);"),
    ("sender_row_overwrite_first","sender_row.rs",
     "return Record::Occupied(value);",
     "self.entries[sender]=None; return Record::Occupied(value);"),
    ("borrowed_uniform_ignore_mismatch","rules.rs",
     "if !previous.exact_eq(value) {\n                    mixed=true;",
     "if false {\n                    mixed=true;"),
    ("shared_payload_wrong_referent","payload.rs",
     "Self { inner: self.inner.clone() }",
     "Self { inner: Arc::new(Payload { bytes: Vec::new() }) }"),
    ("dynamic_tail_ignore_bound","rules.rs",
     "if items.len()>MAX_BATCH_TAIL {return None;}",
     "if false {return None;}"),
    ("dynamic_tail_ignore_length","rules.rs",
     "if left.len()!=right.len() {return false;}",
     "if false {return false;}"),
    ("binary_key_compare_ignores_last_byte", "binary_store.rs",
     "while i < a.len()", "while i < a.len().saturating_sub(1)"),
    ("binary_key_compare_ignores_length", "binary_store.rs",
     "if a.len() != b.len() { return false; }", "if a.len() > b.len() { return false; }"),
    ("binary_index_aliases_first_entry", "binary_store.rs",
     "if same_key(self.entries[i].key.bytes(), key) { return Some(i); }",
     "if same_key(self.entries[i].key.bytes(), key) { return Some(0); }"),
    ("binary_store_drops_existing_value", "binary_store.rs",
     "let prev = share_value(&self.entries[i].value);", "let prev: Option<Blob> = None;"),
    ("binary_store_clears_value_on_put", "binary_store.rs",
     "self.entries[i] = Entry { key, value };", "self.entries[i] = Entry { key, value: None };"),
    ("binary_store_overwrites_unrelated_key", "binary_store.rs",
     "self.entries[i] = Entry { key, value };", "self.entries[0] = Entry { key, value };"),
    ("binary_store_empty_value_disappears", "binary_store.rs",
     "if value.is_none() {", "if value.is_none() || value.as_ref().unwrap().bytes().is_empty() {"),
    ("binary_store_returns_whole_body", "binary_store.rs",
     "slice_subrange(bytes, *start, *end)", "bytes"),

    ("v16_put_wrong_revision", "v16_application_model.rs",
     "next: Keyspace { revision: s.revision + 1, entries: s.entries.insert(key, entry) },",
     "next: Keyspace { revision: s.revision, entries: s.entries.insert(key, entry) },"),
    ("v16_put_reset_version", "v16_application_model.rs",
     "                s.entries[key].version + 1\n            } else { 1 },",
     "                1\n            } else { 1 },"),
    ("v16_delete_keeps_matching_keys", "v16_application_model.rs",
     "entries: s.entries.remove_keys(keys)", "entries: s.entries"),
    ("v16_charge_omits_metadata", "v16_limits.rs",
     ".checked_add(24)?", ".checked_add(0)?"),
    ("v16_charge_rejects_exact_limit", "v16_limits.rs",
     "if bytes <= limit {", "if bytes < limit {"),
    ("v16_counter_accepts_negative", "v16_limits.rs",
     "if counter < 0 { return None; }", "if counter < -1 { return None; }"),
    ("v16_counter_fails_to_increment", "v16_limits.rs",
     "counter.checked_add(1)", "counter.checked_add(0)"),
    ("application_slot_accepts_gap", "application_slot.rs",
     "if slot != next || slot >= GLOBAL_LOG_LIMIT {", "if slot >= GLOBAL_LOG_LIMIT {"),
    ("application_slot_accepts_limit", "application_slot.rs",
     "if slot != next || slot >= GLOBAL_LOG_LIMIT {", "if slot != next || slot > GLOBAL_LOG_LIMIT {"),
    ("application_slot_ignores_batch_kind", "application_slot.rs",
     "if has_batch == empty {", "if false {"),
    ("application_slot_advances_twice", "application_slot.rs",
     "Ok(slot + 1)", "Ok(slot + 2)"),
    ("v16_byte_order_includes_equal", "v16_index.rs",
     "if a[i] < b[i] {", "if a[i] <= b[i] {"),
    ("v16_prefix_skips_increment", "v16_prefix.rs",
     "upper[last] = byte + 1;", "upper[last] = byte;"),
    ("v16_prefix_keeps_suffix", "v16_prefix.rs",
     "slice_subrange(prefix, 0, end_len)", "slice_subrange(prefix, 0, prefix.len())"),
    ("v16_executable_put_wrong_revision", "v16_application.rs",
     "mod_revision: revision,", "mod_revision: create_revision,"),
    ("v16_executable_put_rejects_all_keys", "v16_application.rs",
     "if key.is_empty() {\n            return Err(Error::EmptyKey);", "if true {\n            return Err(Error::EmptyKey);"),
    ("v16_executable_range_ignores_upper", "v16_application.rs",
     "Scan::Interval(self.entries.range(start, Some(end)))", "Scan::Interval(self.entries.range(start, None))"),
    ("v16_executable_range_hides_more", "v16_application.rs",
     "more: !count_only && entries.len() < count", "more: false"),
    ("v16_executable_delete_keeps_key", "v16_application.rs",
     "self.entries.remove(key_bytes(&before.key));", "let _ = key_bytes(&before.key);"),
    ("v16_executable_delete_mutates_on_error", "v16_application.rs",
     "let (matches, requested) = self.plan_delete(span, prev_kv, entries, requested)?;",
     "let (matches, requested) = match self.plan_delete(span, prev_kv, entries, requested) { Ok(matches) => matches, Err(err) => { self.revision = 1; return Err(err); } };"),
    ("v16_executable_batch_repeats_first_operation", "v16_application.rs",
     "let result = self.execute(&operations[i]);", "let result = self.execute(&operations[0]);"),
    ("v16_dispatch_wrong_response_revision", "v16_application.rs",
     "} => self.put(key, value, *prev_kv),",
     "} => { let applied = self.put(key, value, *prev_kv)?; Ok(Applied { revision: 1, ..applied }) },"),
    ("v16_dispatch_omits_previous", "v16_application.rs",
     "} => self.put(key, value, *prev_kv),",
     "} => { let applied = self.put(key, value, *prev_kv)?; Ok(Applied { response: Response::Put { previous: None }, ..applied }) },"),
    ("v16_dispatch_omits_changes", "v16_application.rs",
     "} => self.put(key, value, *prev_kv),",
     "} => { let applied = self.put(key, value, *prev_kv)?; Ok(Applied { changes: Vec::new(), ..applied }) },"),
    ("v16_dispatch_inverts_value_projection", "v16_application.rs",
     "} => self.range(span, *limit, *keys_only, *count_only),",
     "} => self.range(span, *limit, !*keys_only, *count_only),"),
    ("v16_compact_ignores_projection", "v16_application.rs",
     "results.push(projected);", "results.push(Err(Error::EmptyKey));"),
    ("v16_compact_returns_replay_for_empty", "v16_application.rs",
     "Ok(Install::Empty) => Ok(PointInstalled::Empty),", "Ok(Install::Empty) => Ok(PointInstalled::Replay),"),
    ("v16_compact_replays_wrong_operation", "v16_application.rs",
     "_ => (self.execute(&operations[i]), scratch),", "_ => (self.execute(&operations[0]), scratch),"),
    ("v16_fast_range_hides_hit", "v16_application.rs",
     "Ok(PointResult { value, change_count: 0, entry_count: 1 })", "Ok(PointResult { value, change_count: 0, entry_count: 0 })"),
    ("v16_fast_range_skips_scan_limit", "v16_application.rs",
     "if self.limits.scan_entries == 0 { return Err(Error::ScanLimit); }", "if false { return Err(Error::ScanLimit); }"),
    ("v16_fast_range_loses_value", "v16_application.rs",
     "let value = if keep_value { Some(stored.value.share_point()) } else { None };", "let value = None;"),
    ("v16_fast_batch_wrong_position", "v16_application.rs",
     "self.execute_fast_point(&operations[index], keep_value)", "self.execute_fast_point(&operations[0], keep_value)"),
    ("v16_fast_put_omits_commit", "v16_application.rs",
     "self.commit_prepared_put(owned_key, stored);\n        Ok(PointResult", "Ok(PointResult"),
    ("v16_fast_put_wrong_change_count", "v16_application.rs",
     "Ok(PointResult { value: response_value, change_count: 1, entry_count })", "Ok(PointResult { value: response_value, change_count: 0, entry_count })"),
    ("v16_fast_put_loses_previous", "v16_application.rs",
     "let previous_value = if keep_value && prev_kv { Some(old.value.share_point()) } else { None };", "let previous_value = None;"),
    ("v16_fast_put_inverts_prev_kv", "v16_application.rs",
     "let point_plan = self.prepare_put(key, value, prev_kv)?;", "let point_plan = self.prepare_put(key, value, !prev_kv)?;"),
    ("v16_owned_put_inverts_prev_kv", "v16_application.rs",
     "let result = self.put_point_input(key, PutInput::Owned(value), true, keep_value);", "let result = self.put_point_input(key, PutInput::Owned(value), false, keep_value);"),
    ("v16_owned_wrong_position", "v16_application.rs",
     "let cell = &mut points[index];", "let cell = &mut points[0];"),
    ("v16_owned_scalar_key_wrong_body", "v16_application.rs",
     "Self::Scalar(key) => key.as_slice(),", "Self::Scalar(key) => &[],"),
    ("v16_owned_discards_value_bytes", "v16_application.rs",
     "Self::Owned(value) => StoredValue::Heap(value),", "Self::Owned(value) => StoredValue::Heap(SharedPayload::from_vec(Vec::new(), 0).unwrap()),"),
    ("v16_owned_binary_key_wrong_range", "v16_application.rs",
     "vstd::slice::slice_subrange(body, *start, *end)", "vstd::slice::slice_subrange(body, *end, *end)"),
    ("v16_inline_corrupts_copy", "v16_application.rs",
     "bytes[i] = input[i];", "bytes[i] = 0;"),
    ("v16_inline_wrong_length", "v16_application.rs",
     "Self { bytes, len }", "Self { bytes, len: InlineLength::N0 }"),
    ("v16_inline_skips_limit", "v16_application.rs",
     "if bytes.len() > limit { return None; }", "if false { return None; }"),
    ("v16_inline_excludes_boundary", "v16_application.rs",
     "if bytes.len() <= INLINE_VALUE_CAPACITY {", "if bytes.len() < INLINE_VALUE_CAPACITY {"),
    ("v16_inline_put_loses_previous", "v16_application.rs",
     "let result = self.put_point_input(key, PutInput::Inline(value), true, keep_value);", "let result = self.put_point_input(key, PutInput::Inline(value), false, keep_value);"),
    ("v16_inline_reply_drops_bytes", "v16_application.rs",
     "Self::Inline(value) => PointValue::Inline(*value),", "Self::Inline(value) => PointValue::Inline(InlineValue::new(&[])),"),
    ("v16_inline_reply_materializes_heap", "v16_application.rs",
     "Self::Inline(value) => PointValue::Inline(*value),", "Self::Inline(value) => PointValue::Heap(value.materialize_shared()),"),
    ("v16_reply_size_loses_presence_length", "v16_application.rs",
     "Some(value) => value.as_slice().len().checked_add(4)?,", "Some(value) => value.as_slice().len(),"),
    ("v16_reply_size_omits_metadata", "v16_application.rs",
     "key.checked_add(value)?.checked_add(29)", "key.checked_add(value)?.checked_add(5)"),
    ("v16_reply_shape_ignores_exact", "v16_application.rs",
     "if exact { min_reply_count(1, count) } else { count }",
     "count"),
    ("v16_reply_shape_ignores_count_only", "v16_application.rs",
     "let n = if count_only || limit < 0 { 0 }", "let n = if limit < 0 { 0 }"),
    ("v16_reply_bound_loses_change_images", "v16_application.rs",
     "let change_bytes = min_reply_count(shape.images.checked_mul(full_image)?, limits.change_bytes);",
     "let change_bytes = 0;"),
    ("v16_reply_bound_omits_wire_overhead", "v16_application.rs",
     ".checked_add(shape.responses.checked_mul(if shape.keys_only { 5 } else { 9 })?)?;",
     ".checked_add(shape.responses)?;"),
    ("v16_bounded_growth_ignores_cap", "v16_application.rs",
     "else if requested > maximum - requested { maximum }",
     "else if requested > maximum - requested { requested }"),
    ("v16_bounded_growth_drops_item", "v16_application.rs",
     "let item = pending.next().unwrap();\n        next.push(item);",
     "let item = pending.next().unwrap();\n        let _ = item;"),
    ("v16_discarded_batch_repeats_first", "v16_application.rs",
     "let operation = &operations[offset];",
     "let operation = &operations[0];"),
    ("v16_discarded_install_loses_replay", "v16_application.rs",
     "Ok(Install::Replay) => Ok(Discarded::Replay),", "Ok(Install::Replay) => Ok(Discarded::Empty),"),
    # Removing a proof-only lemma call can leave a provable obligation.
    # Instead require the false claim that arbitrary Put inputs preserve bounds.
    ("v16_batch_field_preservation_ignores_input_bounds", "v16_application.rs",
     "#[trigger] fields_bounded(before, key_max, value_max)\n        && input_fields_bounded(operations, key_max, value_max)\n        ==> fields_bounded(after, key_max, value_max)",
     "#[trigger] fields_bounded(before, key_max, value_max)\n        ==> fields_bounded(after, key_max, value_max)"),
    ("v16_discard_scratch_retains_change_owners", "v16_application.rs",
     "changes.clear();\n                scratch.changes = Some(changes);",
     "scratch.changes = Some(changes);"),
    ("v16_discard_delete_scratch_retains_changes", "v16_application.rs",
     "changes.clear();\n                        previous.clear();\n                        scratch.delete",
     "previous.clear();\n                        scratch.delete"),
    ("v16_discard_delete_scratch_retains_previous", "v16_application.rs",
     "previous.clear();\n                        scratch.delete",
     "scratch.delete"),
    ("v16_discard_range_scratch_retains_images", "v16_application.rs",
     "entries.clear();\n                        scratch.range = Some((entries, requested));",
     "scratch.range = Some((entries, requested));"),
    ("v16_discard_delete_staging_retains_images", "v16_application.rs",
     "reusable.clear();\n            *staging = Some((reusable, requested));",
     "*staging = Some((reusable, requested));"),
    ("v16_origin_cursor_wrong_operation", "v16_application.rs",
     "let result = self.owner.inner.application.execute(&self.operations[offset]);",
     "let result = self.owner.inner.application.execute(&self.operations[0]);"),
    ("v16_origin_cursor_finishes_partial_batch", "v16_application.rs",
     "if self.offset != self.operations.len() { return None; }",
     "if false { return None; }"),
    ("v16_canonical_full_ignores_field_check", "v16_application.rs",
     "operations: &[Operation<'_>]) -> (out: Result<Installed, CanonicalInstallError>)\n        requires old(self).valid(),\n        ensures final(self).valid(),\n    {\n        if !put_batch_fields_fit(operations, self.key_max, self.value_max) {",
     "operations: &[Operation<'_>]) -> (out: Result<Installed, CanonicalInstallError>)\n        requires old(self).valid(),\n        ensures final(self).valid(),\n    {\n        if false {"),
    ("v16_canonical_input_accepts_oversize", "v16_application.rs",
     "Operation::Put { key, value, .. } => key.len() <= key_max && value.as_slice().len() <= value_max,",
     "Operation::Put { key, .. } => key.len() <= key_max,"),
    ("v16_install_executes_empty_slot", "v16_application.rs",
     "Ok(Install::Empty) => Ok(Installed::Empty),", "Ok(Install::Empty) => Ok(Installed::Replay),"),
    ("v16_install_rejects_valid_slots", "v16_application.rs",
     "if operations.len() > max_batch {", "if true {"),
    ("v16_replay_aliases_distinct_incarnations", "batch_id.rs",
     "        ((self.sequence, self.proxy), (self.incarnation.client, self.incarnation.sequence))\n    }\n}",
     "        ((self.sequence, self.proxy), (0, self.incarnation.sequence))\n    }\n}"),
    ("v16_installed_batch_reexecutes_on_replay", "application_order.rs",
     "            Some(_) => Install::Replay,", "            Some(id) => Install::Execute(id),"),
    ("canonical_positions_alias_offset", "application_reply.rs",
     "let position = (self.group, self.offset);",
     "let position = (self.group, 0);"),
    ("canonical_positions_finish_early", "application_reply.rs",
     "if self.group == self.counts.len() { return None; }",
     "if self.group == 0 || self.group == self.counts.len() { return None; }"),
    ("reply_pairing_discards_extra_result", "application_reply.rs",
     "if waiters.len() != replies.len()", "if waiters.len() > replies.len()"),

]

def main():
    OUT.mkdir(parents=True,exist_ok=True)
    summary=[]
    for name,file,old,new in CASES:
        with tempfile.TemporaryDirectory(prefix="rabia-mut-") as td:
            p=pathlib.Path(td)
            for src in ("weak_mvc.rs","operational.rs","value_carrying.rs","v16_application_model.rs"):
                shutil.copyfile(ROOT/"spec"/src,p/src)
            for src in ("rules.rs","sender_row.rs","kv.rs","ledger.rs","batch_apply.rs","decided_log.rs","pipeline.rs","sparse_decisions.rs","payload.rs","binary_store.rs","v16_limits.rs","application_slot.rs","application_reply.rs"):
                shutil.copyfile(ROOT/"src"/src,p/src)
            target=p/file
            v16_refinement = file in ("v16_index.rs", "v16_prefix.rs", "v16_application.rs", "application_order.rs", "batch_id.rs")
            if v16_refinement:
                (p/"spec").mkdir()
                (p/"src").mkdir()
                for src in ("v16_application_entry.rs", "v16_application_model.rs"):
                    shutil.copyfile(ROOT/"spec"/src,p/"spec"/src)
                for src in ("v16_application.rs", "v16_index.rs", "v16_prefix.rs", "v16_limits.rs", "payload.rs",
                            "application_order.rs", "application_slot.rs", "batch_id.rs", "kv.rs"):
                    shutil.copyfile(ROOT/"src"/src,p/"src"/src)
                target=p/"src"/file
            s=target.read_text()
            if s.count(old)!=1:
                raise RuntimeError(f"{name}: mutation anchor not unique ({s.count(old)})")
            target.write_text(s.replace(old,new))
            command=[VERUS,"--no-cheating"]
            entry=file
            if v16_refinement:
                # The positive V16 gate checks the trusted index and audits the
                # exact allowlist. These mutants affect executable proof code.
                command=[VERUS,"--crate-type=lib"]
                entry="spec/v16_application_entry.rs"
            if file in ("rules.rs","sender_row.rs","kv.rs","payload.rs","v16_limits.rs","application_slot.rs","application_reply.rs"):
                command.append("--crate-type=lib")
            if file=="binary_store.rs":
                entry="binary_store_entry.rs"
                (p/entry).write_text('mod payload;\nmod binary_store;\nfn main() {}\n')
            if file=="ledger.rs":
                entry="ledger_entry.rs"
                (p/entry).write_text('pub mod kv;\npub mod rules;\npub mod ledger;\nfn main() {}\n')
            if file=="pipeline.rs":
                entry="pipeline_entry.rs"
                (p/entry).write_text('pub mod rules;\npub mod pipeline;\nfn main() {}\n')
            if file=="sparse_decisions.rs":
                entry="sparse_entry.rs"
                (p/entry).write_text('pub mod rules;\npub mod sparse_decisions;\nfn main() {}\n')
            if file=="decided_log.rs":
                entry="decided_log_entry.rs"
                (p/entry).write_text('pub mod rules;\npub mod decided_log;\nfn main() {}\n')
            if file=="batch_apply.rs":
                entry="batch_apply_entry.rs"
                (p/entry).write_text('pub mod kv;\npub mod batch_apply;\nfn main() {}\n')
            proc=subprocess.run(command+[str(p/entry)],cwd=p,
                                capture_output=True,text=True,timeout=120)
            output=proc.stdout+"\n"+proc.stderr
            (OUT/(name+".log")).write_text(output)
            m=re.search(r"verification results::\s*(\d+) verified,\s*(\d+) errors?",output)
            ok=proc.returncode!=0 and m is not None and int(m[2])>0
            line=f"{name}: {'REJECTED (proof error)' if ok else 'FAIL (not a proof rejection)'}; exit={proc.returncode}; counts={m.groups() if m else None}"
            print(line,flush=True)
            summary.append((ok,line))
    (OUT/"summary.txt").write_text("\n".join(x[1] for x in summary)+"\n")
    return 0 if all(x[0] for x in summary) else 1
if __name__=="__main__":
    raise SystemExit(main())
