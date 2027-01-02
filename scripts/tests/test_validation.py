"""Tests for the validation of the AI texts: snapshot, sample, statistics and the guard for final results."""
import contextlib
import io
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "validation"))

import make_sheet
import results
from claims import SAMPLE_SIZE, build_frame, draw_sample, load_texts, split_sentences


def labelled(rows, label="s", severity="", error=""):
    """Copies of the rows with the same final label everywhere."""
    return [{**r, "final_label": label, "final_severity": severity, "final_error_type": error, "owner_note": ""}
            for r in rows]


class ClaimTests(unittest.TestCase):
    def test_sentences(self):
        text = "<p><b>Title</b>\nThe rate is 0.75% now. It uses Law No. 92/2019 and S.I. 158 of 2014.</p><li>Last one.</li>"
        self.assertEqual(split_sentences(text), [
            "Title", "The rate is 0.75% now.", "It uses Law No. 92/2019 and S.I. 158 of 2014.", "Last one."])

    def test_headings_are_not_claims(self):
        texts = [{"text_id": "a", "text_type": "overview", "where": "", "text": "<b>Title</b>\nA claim."}]
        self.assertEqual([c["claim"] for c in build_frame(texts)], ["A claim."])

    def test_sample_is_stratified_and_repeatable(self):
        frame = build_frame(load_texts())
        sample = draw_sample(frame)
        self.assertEqual(sample, draw_sample(frame))
        self.assertNotEqual(sample, draw_sample(frame, seed=1))
        self.assertEqual(len({c["claim_id"] for c in sample}), 90)
        for text_type, size in SAMPLE_SIZE.items():
            self.assertEqual(sum(c["text_type"] == text_type for c in sample), size)


class CommittedFilesTests(unittest.TestCase):
    def setUp(self):
        self.frame = build_frame(load_texts())
        self.sample = draw_sample(self.frame)
        self.rows = results.read_sheet()

    def test_snapshot_and_sheet_are_unchanged(self):
        manifest = results.check_snapshot()
        self.assertEqual(manifest["texts"], len(load_texts()))
        results.check_sheet(self.rows, self.sample)

    def test_source_data_comes_from_the_snapshot(self):
        built = {r["claim_id"]: r for r in make_sheet.build_rows()}
        for row in self.rows:
            for column in ("source_data", *results.AI):
                self.assertEqual(results._letters(row[column]), results._letters(built[row["claim_id"]][column]))

    def test_checks_name_only_sampled_claims(self):
        ids = {c["claim_id"] for c in self.sample}
        for check in results.load_checks().values():
            self.assertLessEqual(set(check["flagged"]), set(check["covered"]))
            self.assertLessEqual(set(check["covered"]), ids)

    def test_ai_proposals_are_allowed_labels(self):
        self.assertEqual(len(results.judgements(self.rows, self.sample, results.AI)), 90)

    def test_report_fits_the_sheet(self):
        provisional = any(not r["final_label"].strip() for r in self.rows)
        proposed = results.judgements(self.rows, self.sample, results.AI)
        items = proposed if provisional else results.final_judgements(self.rows, self.sample)
        expected = results.fill_report(items, proposed, self.frame, results.check_snapshot(), provisional)
        report = (ROOT / "validation" / "REPORT.md").read_text(encoding="utf-8")
        self.assertEqual(report, expected, "run validation/results.py again")


class GuardTests(unittest.TestCase):
    def setUp(self):
        self.sample = draw_sample(build_frame(load_texts()))
        self.rows = labelled(results.read_sheet())

    def test_one_missing_label_stops_final_results(self):
        self.assertEqual(len(results.final_judgements(self.rows, self.sample)), 90)
        self.rows[40]["final_label"] = " "
        with self.assertRaises(results.LabelsMissing):
            results.final_judgements(self.rows, self.sample)

    def test_command_writes_no_report_without_labels(self):
        self.rows[0]["final_label"] = ""
        with mock.patch.object(results, "read_sheet", return_value=self.rows), \
                mock.patch.object(Path, "write_text") as write, self.assertRaises(SystemExit) as stop:
            results.main([])
        write.assert_not_called()
        self.assertIn("1 of 90 final labels are missing", str(stop.exception))

    def test_provisional_report_says_so(self):
        self.rows[0]["final_label"] = ""
        with mock.patch.object(results, "read_sheet", return_value=self.rows), \
                mock.patch.object(Path, "write_text") as write, contextlib.redirect_stdout(io.StringIO()):
            results.main(["--provisional"])
        self.assertIn("PROVISIONAL", write.call_args[0][0])

    def test_error_needs_severity_and_type(self):
        self.rows[0]["final_label"] = "c"
        with self.assertRaises(results.SheetError):
            results.final_judgements(self.rows, self.sample)
        self.rows[0].update(final_severity="h", final_error_type="Number")
        first = results.final_judgements(self.rows, self.sample)[0]
        self.assertEqual((first["label"], first["severity"], first["error_type"]), ("contradicted", "high", "number"))

    def test_unknown_label_is_refused(self):
        self.rows[0]["final_label"] = "maybe"
        with self.assertRaises(results.SheetError):
            results.final_judgements(self.rows, self.sample)

    def test_changed_dropped_or_doubled_claims_are_refused(self):
        changed = [{**self.rows[0], "claim": "Another claim."}, *self.rows[1:]]
        for rows in (changed, self.rows[1:], [*self.rows, self.rows[0]]):
            with self.assertRaises(results.SheetError):
                results.check_sheet(rows, self.sample)

    def test_labelled_sheet_is_not_overwritten(self):
        with mock.patch.object(make_sheet, "read_sheet", return_value=self.rows), self.assertRaises(SystemExit):
            make_sheet.main()

    def test_sheet_saved_by_excel_can_be_read(self):
        text = "claim_id{0}claim{0}final_label\r\na.1{0}\"Őrség, 1%\nnext\"{0}s\r\n"
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "sheet.csv"
            for separator, encoding in ((";", "utf-8-sig"), (",", "utf-8"), (";", "cp1250")):
                path.write_bytes(text.format(separator).encode(encoding))
                self.assertEqual(results.read_sheet(path),
                                 [{"claim_id": "a.1", "claim": "Őrség, 1%\nnext", "final_label": "s"}])


class StatisticsTests(unittest.TestCase):
    @staticmethod
    def items(**hits):
        return [{"text_type": t, "label": "contradicted" if i < h else "supported", "severity": "high" if i < h else ""}
                for t, (h, n) in hits.items() for i in range(n)]

    def test_wilson_interval(self):
        low, high = results.wilson(0.1, 50)  # published value for 5 of 50
        self.assertAlmostEqual(low, 0.0435, places=3)
        self.assertAlmostEqual(high, 0.2136, places=3)
        self.assertEqual(results.wilson(0.0, 25)[0], 0.0)
        self.assertGreater(results.wilson(0.0, 25)[1], 0.1)

    def test_overall_share_is_weighted(self):
        shares = results.share_by_type(self.items(a=(5, 10), b=(0, 10)), {"a": 10, "b": 90},
                                       lambda i: i["label"] == "contradicted")
        self.assertEqual(shares["a"]["share"], 0.5)
        self.assertAlmostEqual(shares["overall"]["share"], 0.05)
        self.assertAlmostEqual(shares["overall"]["effective_n"], 100 ** 2 / (10 * 1 + 10 * 81))

    def test_equal_weights_keep_the_sample_size(self):
        shares = results.share_by_type(self.items(a=(1, 10), b=(1, 10)), {"a": 50, "b": 50}, lambda i: False)
        self.assertAlmostEqual(shares["overall"]["effective_n"], 20)

    def test_agreement(self):
        def labels(*names):
            return [{"claim_id": str(i), "label": n} for i, n in enumerate(names)]
        s, c = "supported", "contradicted"
        result = results.agreement(labels(s, s, c, c), labels(s, s, c, s))
        self.assertEqual(result["same"], 0.75)
        self.assertAlmostEqual(result["kappa"], 0.5)
        self.assertEqual(result["changed"], [("3", c, s)])
        self.assertIsNone(results.agreement(labels(s, s), labels(s, s))["kappa"])

    def test_check_performance(self):
        items = [{"claim_id": i, "label": label} for i, label in
                 (("a", "contradicted"), ("b", "contradicted"), ("c", "supported"), ("d", "not verifiable"))]
        checks = {"x": {"covered": ["a", "c", "d"], "flagged": ["a", "d"]}}
        self.assertEqual(results.check_performance(items, checks), [
            {"name": "x", "covered": 3, "caught": 1, "wrong": 2, "false_alarms": 1, "others": 2}])

    def test_judgement_limits(self):
        def judge(upper, high):
            return results.overall_judgement({"overall": {"interval": (0, upper)}}, {"overall": {"hits": high}})
        self.assertEqual(judge(0.09, 0), "Acceptable")
        self.assertEqual(judge(0.09, 1), "Acceptable with limits")
        self.assertEqual(judge(0.10, 0), "Acceptable with limits")
        self.assertEqual(judge(0.20, 0), "Not acceptable")


if __name__ == "__main__":
    unittest.main()
