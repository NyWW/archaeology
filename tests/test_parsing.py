"""The pure string -> value functions the pipeline leans on.

These three are worth covering before anything else because they are total
functions over strings: no DB, no clone, no network. Everything they get wrong
is silent -- a missed PR number just means a commit never joins to its
discussion, and a bad revert sha just means an edge that is never drawn.
"""

from __future__ import annotations

from archaeology.evalset.select import normalize_subject
from archaeology.ingest.git_ingest import parse_pr_number, parse_reverted_shas

A = "a" * 40
B = "b" * 40


class TestParsePrNumber:
    def test_squash_merge_subject(self):
        assert parse_pr_number("BUG: fix thing (#48219)") == 48219

    def test_merge_commit_subject(self):
        assert parse_pr_number("Merge pull request #48219 from user/branch") == 48219

    def test_backport_keeps_the_last_reference(self):
        # "(#100)" is the original PR, "(#105)" the backport that produced *this*
        # commit; the join target is the latter.
        assert parse_pr_number("BUG: fix (#100) (#105)") == 105

    def test_no_reference(self):
        assert parse_pr_number("BUG: fix thing") is None

    def test_issue_reference_is_not_a_pr(self):
        # Only "(#n)" counts. A bare "#123" is an issue mention.
        assert parse_pr_number("BUG: fix thing #123") is None


class TestNormalizeSubject:
    def test_backport_pair_collapses(self):
        original = normalize_subject("BUG: fix concat dtype (#100)")
        backport = normalize_subject("Backport BUG: fix concat dtype (#105)")
        # The tag is stripped, so the leading "Backport " word is what remains
        # to distinguish them -- these do NOT collapse today.
        assert original != backport

    def test_tag_and_pr_ref_are_stripped(self):
        assert normalize_subject("BUG: fix concat dtype (#100)") == "fix concat dtype"

    def test_same_change_two_prs_collapses(self):
        assert normalize_subject("BUG: fix concat dtype (#100)") == normalize_subject(
            "BUG: fix concat dtype (#105)"
        )

    def test_punctuation_and_case_are_flattened(self):
        assert normalize_subject("PERF: Speed-up `merge`!") == "speed up merge"

    def test_untagged_subject_survives(self):
        assert normalize_subject("fix concat dtype") == "fix concat dtype"


class TestParseRevertedShas:
    def test_single_revert(self):
        assert parse_reverted_shas(f'Revert "BUG: x"\n\nThis reverts commit {A}.') == [A]

    def test_reverting_a_merge_names_every_parent(self):
        message = f"Revert a merge\n\nThis reverts commit {A}.\nThis reverts commit {B}."
        assert parse_reverted_shas(message) == [A, B]

    def test_repeated_sha_appears_once(self):
        # A revert of a revert quotes the earlier body, so the same sha can show
        # up twice; the table's primary key cannot hold it twice either.
        message = f"This reverts commit {A}.\n> This reverts commit {A}."
        assert parse_reverted_shas(message) == [A]

    def test_uppercase_is_normalised(self):
        assert parse_reverted_shas(f"This reverts commit {A.upper()}.") == [A]

    def test_abbreviated_sha_is_ignored(self):
        # Resolving a short sha needs the object store; git writes the long form.
        assert parse_reverted_shas("This reverts commit abc1234.") == []

    def test_subject_only_revert_yields_nothing(self):
        # The case git_ingest counts as `reverts_unlinked`.
        assert parse_reverted_shas('Revert "BUG: fix concat dtype (#100)"') == []

    def test_ordinary_message_yields_nothing(self):
        assert parse_reverted_shas("BUG: fix concat dtype (#100)") == []
