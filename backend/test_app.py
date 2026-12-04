import unittest

from app import MAX_SAMPLES, MIN_SAMPLES, validate_samples


class ValidateSamplesTests(unittest.TestCase):
    def test_accepts_range_boundaries(self):
        self.assertTrue(validate_samples(MIN_SAMPLES))
        self.assertTrue(validate_samples(MAX_SAMPLES))

    def test_rejects_out_of_range_values(self):
        self.assertFalse(validate_samples(MIN_SAMPLES - 1))
        self.assertFalse(validate_samples(MAX_SAMPLES + 1))

    def test_rejects_boolean_and_string_values(self):
        self.assertFalse(validate_samples(True))
        self.assertFalse(validate_samples("1000"))


if __name__ == "__main__":
    unittest.main()
