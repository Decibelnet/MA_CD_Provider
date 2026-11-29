import unittest
from scripts.validate_publication_tags import IMAGE, validate

class PublicationTags(unittest.TestCase):
    def test_policy(self):
        main = "refs/heads/main"
        tag = "refs/tags/v2.10.13-cd-sequential-test1"
        a, b, c = [f"{IMAGE}:{x}" for x in ("2.10.13", "latest", tag.split("/")[-1])]
        cases = [
            ("push", main, [a,b], True),
            ("push", tag, [c], True),
            ("push", tag, [c,b], False),
            ("push", tag, [c,a], False),
            ("push", tag, [a], False),
            ("push", main, [a], False),
            ("push", main, [b], False),
            ("push", tag, [c,c], False),
            ("push", tag, [], False),
            ("push", tag, ["other/"+c], False),
            ("push", "refs/heads/test", [c], False),
            ("workflow_dispatch", main, [a,b], False),
            ("push", "refs/tags/vbad/slash", [c], False),
            ("push", main, [b,a], True),
        ]
        for event, ref, tags, allowed in cases:
            with self.subTest(event=event, ref=ref, tags=tags):
                if allowed:
                    self.assertCountEqual(validate(event, ref, "\n".join(tags)), tags)
                else:
                    with self.assertRaises(ValueError):
                        validate(event, ref, "\n".join(tags))

if __name__ == "__main__":
    unittest.main()
