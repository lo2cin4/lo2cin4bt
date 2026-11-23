import unittest

from app.runtime.run_progress import build_progress_event, native_backtest_work_progress, prepared_progress_should_publish, validate_progress_event


class SourcePreparationProgressTest(unittest.TestCase):
    def test_source_complete_and_prepared_counts_are_visible(self):
        done = native_backtest_work_progress({'phase': 'source_preparation_complete'})
        self.assertEqual(done['message'], 'Source data preparation complete')
        for phase in ('source_candidate_binding', 'source_candidate_materialization'):
            progress = native_backtest_work_progress({'phase': phase, 'candidate_prepared': 19, 'candidate_completed': 0, 'candidate_total': 100})
            self.assertEqual((progress['current'], progress['total']), (19, 100))
            self.assertIn('Preparing', progress['message'])
            self.assertEqual(progress['substep'], 'engine_prepare')
            event = build_progress_event(major_stage='backtester', substep_total=5, **progress)
            checked = validate_progress_event(event)
            self.assertEqual((checked['unit_current'], checked['unit_total']), (19, 100))
            self.assertEqual(checked['substep_current'], 1)

    def test_bad_prepared_count_is_not_reported_as_completed(self):
        progress = native_backtest_work_progress({'phase': 'source_candidate_binding', 'candidate_prepared': 101, 'candidate_completed': 0, 'candidate_total': 100})
        self.assertNotIn('current', progress)
        self.assertNotIn('total', progress)

    def test_prepared_milestones_are_coalesced_without_filtering_completed(self):
        last = None
        published = []
        for count in range(1, 101):
            event = {'phase': 'source_candidate_materialization', 'candidate_prepared': count, 'candidate_total': 100}
            if prepared_progress_should_publish(event, last):
                published.append(count)
                last = (event['phase'], count)
            self.assertFalse(prepared_progress_should_publish(event, last))
        self.assertEqual(published, [1, *range(5, 101, 5)])
        self.assertLess(len(published), 100)
        self.assertTrue(prepared_progress_should_publish({'candidate_completed': 19, 'candidate_total': 100}, last))
        self.assertTrue(prepared_progress_should_publish({'phase': 'source_candidate_binding', 'candidate_prepared': 2, 'candidate_total': 100}, last))


if __name__ == '__main__':
    unittest.main()
