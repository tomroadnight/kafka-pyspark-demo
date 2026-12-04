import unittest

from worker import parse_request


class ParseRequestTests(unittest.TestCase):
    def test_accepts_valid_request(self):
        request = parse_request(
            b'{"job_id":"job-1","backend":"backend-1","samples":1000}'
        )
        self.assertEqual(request["job_id"], "job-1")

    def test_rejects_malformed_json(self):
        self.assertIsNone(parse_request(b"{"))

    def test_rejects_invalid_samples(self):
        self.assertIsNone(
            parse_request(
                b'{"job_id":"job-1","backend":"backend-1","samples":999}'
            )
        )

    def test_rejects_boolean_samples(self):
        self.assertIsNone(
            parse_request(
                b'{"job_id":"job-1","backend":"backend-1","samples":true}'
            )
        )


if __name__ == "__main__":
    unittest.main()
