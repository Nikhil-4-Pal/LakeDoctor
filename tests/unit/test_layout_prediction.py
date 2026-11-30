import unittest

from lakedoctor.prediction.layout import FileRange, candidate_bytes, predict_sorted


class LayoutPredictionTests(unittest.TestCase):
    def test_inclusive_intersection(self):
        files = [FileRange(20, 1, 10), FileRange(30, 10, 20)]
        self.assertEqual(candidate_bytes(files, 10, 10), 50)
        self.assertEqual(candidate_bytes(files, 11, 12), 30)
        self.assertEqual(candidate_bytes(files, 21, 22), 0)

    def test_missing_bounds_retained(self):
        self.assertEqual(candidate_bytes([FileRange(20, None, 10)], 50, 60), 20)
        with self.assertRaises(ValueError):
            predict_sorted([FileRange(20, None, 10)], 10)

    def test_uniform_preserves_bytes_and_domain(self):
        files = predict_sorted([FileRange(101, 1, 100)], 30)
        self.assertEqual(len(files), 4)
        self.assertEqual(sum(f.size_bytes for f in files), 101)
        self.assertEqual((files[0].lo, files[-1].hi), (1, 100))
        self.assertEqual(candidate_bytes(files, 1, 100), 101)

    def test_sample_models_skew(self):
        original = [FileRange(100, 1, 100)]
        uniform = predict_sorted(original, 25)
        sampled = predict_sorted(original, 25, [1]*90 + [100]*10)
        self.assertGreater(candidate_bytes(sampled, 1, 1), candidate_bytes(uniform, 1, 1))

    def test_duplicate_keys_retained(self):
        files = predict_sorted([FileRange(100, 7, 7)], 25, [7]*100)
        self.assertEqual(candidate_bytes(files, 7, 7), 100)

    def test_insufficient_sample_abstains(self):
        with self.assertRaises(ValueError):
            predict_sorted([FileRange(100, 1, 100)], 25, [1, 2])

    def test_sample_outside_domain(self):
        with self.assertRaises(ValueError):
            predict_sorted([FileRange(100, 1, 100)], 25, [0]*100)

    def test_invalid_inputs(self):
        with self.assertRaises(ValueError):
            FileRange(0, 1, 10)
        with self.assertRaises(ValueError):
            FileRange(10, 10, 1)
        with self.assertRaises(ValueError):
            predict_sorted([FileRange(10, 1, 10)], 0)
        with self.assertRaises(ValueError):
            candidate_bytes([], 10, 1)

    def test_prediction_can_show_regression(self):
        # Existing clustered layout can be better for a narrow predicate.
        original = [FileRange(10, 1, 1), FileRange(90, 2, 100)]
        predicted = predict_sorted(original, 50)
        self.assertLess(candidate_bytes(original, 1, 1) - candidate_bytes(predicted, 1, 1), 0)
