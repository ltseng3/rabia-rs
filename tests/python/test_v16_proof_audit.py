import unittest

from checks import check_v16_application_proof as audit


class V16ProofAuditTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.sources = audit.read_sources()

    def changed(self, source, old, new):
        sources = dict(self.sources)
        self.assertIn(old, sources[source])
        sources[source] = sources[source].replace(old, new, 1)
        return sources

    def test_accepts_current_sources_and_comments(self):
        self.assertEqual(audit.audit_sources(self.sources), audit.EXCLUDED)
        sources = self.changed(
            "src/v16_application.rs",
            "verus! {",
            'verus! { /* #[verifier::external] /* cfg!(test) */ include!("alternate.rs"); */',
        )
        self.assertEqual(audit.audit_sources(sources), audit.EXCLUDED)

    def test_rejects_cfg_and_cfg_attr_in_shared_code(self):
        for annotation in (
            "#[cfg /* selects a different body */ (verus_keep_ghost)]",
            "#[cfg_attr(verus_keep_ghost, verifier::external)]",
        ):
            with self.subTest(annotation=annotation):
                sources = self.changed("src/v16_application.rs", "verus! {", f"verus! {{ {annotation}")
                with self.assertRaisesRegex(audit.SourceAuditError, "unexpected attribute"):
                    audit.audit_sources(sources)

    def test_rejects_cfg_macro_and_code_inclusion(self):
        for macro in ("cfg /* hidden */ !(verus_keep_ghost)", 'include!("alternate.rs")'):
            with self.subTest(macro=macro):
                sources = self.changed("src/v16_application.rs", "verus! {", f"verus! {{ {macro};")
                with self.assertRaisesRegex(audit.SourceAuditError, "unexpected macro"):
                    audit.audit_sources(sources)

    def test_rejects_verifier_external_and_unchecked_code(self):
        sources = self.changed("src/v16_application.rs", "verus! {", "verus! { #[verifier::external]")
        with self.assertRaisesRegex(audit.SourceAuditError, "unexpected attribute"):
            audit.audit_sources(sources)
        sources = dict(self.sources)
        sources["src/v16_application.rs"] += "\nfn alternate_apply() {}\n"
        with self.assertRaisesRegex(audit.SourceAuditError, "outside the verified verus! blocks"):
            audit.audit_sources(sources)

    def test_rejects_unreviewed_proof_dependency_and_cargo_redirect(self):
        sources = dict(self.sources)
        sources[audit.ENTRY] += "\nmod extra;\n"
        with self.assertRaisesRegex(audit.SourceAuditError, "proof module graph"):
            audit.audit_sources(sources)
        sources = self.changed(
            "src/lib.rs",
            "pub mod v16_application;",
            '#[cfg_attr(not(verus_keep_ghost), path = "alternate.rs")] pub(crate) mod v16_application;',
        )
        with self.assertRaisesRegex(audit.SourceAuditError, "Cargo module route"):
            audit.audit_sources(sources)

    def test_rejects_change_to_the_reviewed_index(self):
        sources = dict(self.sources)
        sources[audit.INDEX] += "\n// different reviewed bytes\n"
        with self.assertRaisesRegex(audit.SourceAuditError, "reviewed byte-index source has changed"):
            audit.audit_sources(sources)


if __name__ == "__main__":
    unittest.main()
