"""Check active knowledge links, discoverability, recorded review age, and ADRs.

Historical documents under docs/archive are excluded. Individual ADR records
under docs/adr/ use YAML frontmatter and are excluded from the review deadline
while remaining subject to link, discoverability, and frontmatter checks.

Inline local links and ATX heading fragments (including duplicate headings) are
checked. Fenced code and external URLs are ignored. Reference links, HTML anchors,
Setext headings, link titles, and paths containing spaces or parentheses are
outside this check. Prose accuracy still requires human review.
"""

import re
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from urllib.parse import unquote, urlsplit

import pytest
import yaml

ADR_STATUSES = frozenset({"Proposed", "Accepted", "Deprecated", "Superseded"})
ADR_RELATIONSHIP_KEYS = ("updates", "supersedes")
ADR_DISALLOWED_RELATIONSHIP_KEYS = ("updated_by", "superseded_by")


def find_repository_documents(root: Path) -> set[Path]:
    return (
        set(root.glob("*.md"))
        | set(root.glob("docs/**/*.md"))
        | set(root.glob("src/**/*.md"))
        | set(root.glob("examples/**/*.md"))
    ) - set(root.glob("docs/archive/**/*.md"))


def find_adr_documents(root: Path) -> set[Path]:
    return {path for path in root.glob("docs/adr/*.md") if path.name != "README.md"}


def check_document_reviews(root: Path, now: datetime) -> None:
    """Require valid metadata and no review older than seven days."""
    documents = (
        find_repository_documents(root) - {root / "CLA.md"} - find_adr_documents(root)
    )
    reviews: list[tuple[datetime, Path]] = []
    for document in sorted(documents):
        path = document.relative_to(root)
        header = re.match(
            r"\A<!-- knowledge\n(.*?)\n-->(?:\n|$)",
            document.read_text(encoding="utf-8"),
            re.DOTALL,
        )
        assert header, f"{path}: missing leading knowledge metadata with last_checked"
        error = (
            f"{path}: last_checked must be a UTC timestamp string: "
            '"YYYY-MM-DDTHH:MM:SSZ"'
        )
        try:
            metadata = yaml.safe_load(header[1])
        except yaml.YAMLError as exc:
            raise AssertionError(error) from exc
        assert isinstance(metadata, dict), error
        timestamp = metadata.get("last_checked")
        assert isinstance(timestamp, str), error
        assert re.fullmatch(
            r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z", timestamp
        ), error
        try:
            checked_at = datetime.fromisoformat(timestamp)
        except ValueError as exc:
            raise AssertionError(error) from exc
        assert checked_at <= now, f"{path}: last_checked {timestamp} is in the future"
        reviews.append((checked_at, path))

    assert reviews, "No knowledge documents found"
    checked_at, oldest_document = min(reviews)
    assert now - checked_at <= timedelta(days=7), (
        f"{oldest_document}: last_checked {checked_at.strftime('%Y-%m-%dT%H:%M:%SZ')} "
        "is more than seven days old; review the document and update its metadata"
    )


def test_repository_documentation_reviews() -> None:
    check_document_reviews(Path(__file__).resolve().parents[1], datetime.now(UTC))


@pytest.mark.parametrize(
    "age",
    [timedelta(0), timedelta(days=7), timedelta(days=7, seconds=1), timedelta(days=8)],
)
def test_document_review_deadline(tmp_path: Path, age: timedelta) -> None:
    now = datetime(2026, 9, 9, 12, tzinfo=UTC)
    (tmp_path / "README.md").write_text(
        '<!-- knowledge\nlast_checked: "2026-09-09T12:00:00Z"\n-->\n# Index\n',
        encoding="utf-8",
    )
    oldest_document = tmp_path / "docs" / "guide.md"
    oldest_document.parent.mkdir()
    timestamp = (now - age).strftime("%Y-%m-%dT%H:%M:%SZ")
    oldest_document.write_text(
        f'<!-- knowledge\nlast_checked: "{timestamp}"\n-->\n# Guide\n',
        encoding="utf-8",
    )
    if age == timedelta(days=8):
        (oldest_document.parent / "a-newer.md").write_text(
            '<!-- knowledge\nlast_checked: "2026-09-02T11:59:59Z"\n-->\n# Newer\n',
            encoding="utf-8",
        )

    if age > timedelta(days=7):
        with pytest.raises(
            AssertionError, match=rf"docs/guide.md.*{re.escape(timestamp)}"
        ):
            check_document_reviews(tmp_path, now)
    else:
        check_document_reviews(tmp_path, now)


@pytest.mark.parametrize(
    "path",
    [
        "GUIDE.md",
        "docs/nested/guide.md",
        "docs/plans/done.md",
        "src/component/guide.md",
        "examples/demo/README.md",
        "examples/demo/guide.md",
    ],
)
def test_every_knowledge_document_requires_metadata(tmp_path: Path, path: str) -> None:
    document = tmp_path / path
    document.parent.mkdir(parents=True, exist_ok=True)
    document.write_text("# Guide\n", encoding="utf-8")
    with pytest.raises(AssertionError, match=re.escape(path)):
        check_document_reviews(tmp_path, datetime(2026, 9, 9, tzinfo=UTC))


@pytest.mark.parametrize(
    "metadata",
    [
        "last_checked: [",
        "[]",
        "title: Guide",
        "last_checked: null",
        "last_checked: 2026-09-08T00:00:00Z",
        'last_checked: "2026-09-08"',
        'last_checked: "2026-09-08T00:00:00"',
        'last_checked: "2026-09-08T08:00:00+08:00"',
        'last_checked: "2026-02-30T00:00:00Z"',
        'last_checked: "2026-09-09T00:00:01Z"',
    ],
)
def test_invalid_document_review_metadata(tmp_path: Path, metadata: str) -> None:
    (tmp_path / "README.md").write_text(
        f"<!-- knowledge\n{metadata}\n-->\n# Guide\n", encoding="utf-8"
    )
    with pytest.raises(AssertionError, match=r"README.md.*last_checked"):
        check_document_reviews(tmp_path, datetime(2026, 9, 9, tzinfo=UTC))


def test_review_metadata_must_start_document(tmp_path: Path) -> None:
    (tmp_path / "README.md").write_text(
        '# Guide\n<!-- knowledge\nlast_checked: "2026-09-09T00:00:00Z"\n-->\n',
        encoding="utf-8",
    )
    with pytest.raises(AssertionError, match=r"README.md"):
        check_document_reviews(tmp_path, datetime(2026, 9, 9, tzinfo=UTC))


def test_legal_and_template_files_do_not_require_reviews(
    tmp_path: Path,
) -> None:
    (tmp_path / "README.md").write_text(
        '<!-- knowledge\nlast_checked: "2026-09-09T00:00:00Z"\n-->\n# Index\n',
        encoding="utf-8",
    )
    for path in ("CLA.md", ".github/pull_request_template.md"):
        document = tmp_path / path
        document.parent.mkdir(parents=True, exist_ok=True)
        document.write_text("# Historical or template content\n", encoding="utf-8")
    check_document_reviews(tmp_path, datetime(2026, 9, 9, tzinfo=UTC))


def read_document_lines(document: Path) -> list[tuple[int, str]]:
    """Return source lines outside fenced code with their original line numbers."""
    lines: list[tuple[int, str]] = []
    fence = ""
    for number, line in enumerate(document.read_text(encoding="utf-8").splitlines(), 1):
        marker = re.match(r"^ {0,3}(`{3,}|~{3,})", line)
        if marker:
            delimiter = marker[1]
            if not fence:
                fence = delimiter
            elif delimiter[0] == fence[0] and len(delimiter) >= len(fence):
                fence = ""
        elif not fence:
            lines.append((number, line))
    return lines


def find_heading_anchors(lines: list[tuple[int, str]]) -> set[str]:
    anchors: set[str] = set()
    for _, line in lines:
        heading = re.match(r"^ {0,3}#{1,6}\s+(.+?)(?:\s+#+)?$", line)
        if heading:
            slug = re.sub(r"[^\w\- ]", "", heading[1].lower()).replace(" ", "-")
            anchor = slug
            suffix = 0
            while anchor in anchors:
                suffix += 1
                anchor = f"{slug}-{suffix}"
            anchors.add(anchor)
    return anchors


def check_document_links(root: Path) -> None:
    documents = find_repository_documents(root)
    knowledge = {
        document for document in documents if document.is_relative_to(root / "docs")
    } | {root / "ARCHITECTURE.md"}
    links: dict[Path, set[Path]] = {document: set() for document in documents}

    lines_by_document = {
        document: read_document_lines(document) for document in documents
    }
    anchors_by_document = {
        document: find_heading_anchors(lines)
        for document, lines in lines_by_document.items()
    }

    for document, lines in lines_by_document.items():
        for number, line in lines:
            for destination in re.findall(r"\[[^\]\n]+\]\(([^()\s]+)\)", line):
                url = urlsplit(destination)
                if url.scheme or url.netloc:
                    continue
                target = (
                    (document.parent / unquote(url.path)).resolve()
                    if url.path
                    else document
                )
                assert target.exists(), (
                    f"Broken link: {document.relative_to(root)}:{number}: {destination}"
                )
                if url.fragment and target in anchors_by_document:
                    assert unquote(url.fragment) in anchors_by_document[target], (
                        f"Broken heading: {document.relative_to(root)}:{number}: "
                        f"{destination}"
                    )
                links[document].add(target)

    reached: set[Path] = set()
    pending = {root / "AGENTS.md"}
    while pending:
        document = pending.pop()
        reached.add(document)
        pending.update(links.get(document, set()) - reached)

    orphans = sorted(str(path.relative_to(root)) for path in knowledge - reached)
    assert not orphans, "Link from AGENTS.md or a reachable document:\n" + "\n".join(
        orphans
    )


def test_repository_documentation_links() -> None:
    check_document_links(Path(__file__).resolve().parents[1])


@pytest.mark.parametrize("archived", [False, True])
def test_archived_plans_are_excluded_from_knowledge_checks(
    tmp_path: Path, archived: bool
) -> None:
    metadata = '<!-- knowledge\nlast_checked: "2026-09-09T00:00:00Z"\n-->\n'
    (tmp_path / "AGENTS.md").write_text(
        metadata + "# Index\n[Architecture](ARCHITECTURE.md)\n", encoding="utf-8"
    )
    (tmp_path / "ARCHITECTURE.md").write_text(
        metadata + "# Architecture\n", encoding="utf-8"
    )
    directory = tmp_path / ("docs/archive/plans" if archived else "docs/plans")
    directory.mkdir(parents=True)
    (directory / "completed.md").write_text(
        "# Completed plan\n[Old source](missing.py)\n", encoding="utf-8"
    )
    now = datetime(2026, 9, 9, tzinfo=UTC)

    if archived:
        check_document_reviews(tmp_path, now)
        check_document_links(tmp_path)
    else:
        with pytest.raises(
            AssertionError, match=r"docs/plans/completed.md.*last_checked"
        ):
            check_document_reviews(tmp_path, now)
        with pytest.raises(
            AssertionError, match=r"Broken link: docs/plans/completed.md"
        ):
            check_document_links(tmp_path)


@pytest.mark.parametrize("destination", ["#missing", "guide.md#missing"])
def test_document_links_reject_missing_headings(
    tmp_path: Path, destination: str
) -> None:
    (tmp_path / "AGENTS.md").write_text(
        f"# Index\n[Architecture](ARCHITECTURE.md)\n[Guide]({destination})\n"
    )
    (tmp_path / "ARCHITECTURE.md").write_text("# Architecture\n")
    (tmp_path / "guide.md").write_text("# Guide\n```markdown\n# Missing\n```\n")
    with pytest.raises(AssertionError, match=r"Broken heading: AGENTS.md"):
        check_document_links(tmp_path)


def test_document_links_accept_heading_fragments(tmp_path: Path) -> None:
    (tmp_path / "AGENTS.md").write_text(
        "# Index\n[Self](#index)\n[Architecture](ARCHITECTURE.md#state--ownership)\n"
        "[Repeated](ARCHITECTURE.md#state--ownership-1)\n"
        "[Unicode](ARCHITECTURE.md#%E7%8A%B6%E6%80%81)\n"
        "[Archived](docs/archive/plans/old.md#obsolete)\n"
    )
    (tmp_path / "ARCHITECTURE.md").write_text(
        "# Architecture\n## State & `Ownership`\n## State & `Ownership`\n## 状态\n"
    )
    archived = tmp_path / "docs/archive/plans/old.md"
    archived.parent.mkdir(parents=True)
    archived.write_text("Historical content\n")
    check_document_links(tmp_path)


def parse_adr_record(document: Path, root: Path) -> tuple[str, dict[str, object], str]:
    path = document.relative_to(root)
    content = document.read_text(encoding="utf-8")
    frontmatter = re.match(r"\A---\n(.*?)\n---\n(.*)", content, re.DOTALL)
    assert frontmatter, f"{path}: missing leading YAML frontmatter"
    yaml_error = f"{path}: invalid YAML frontmatter"
    try:
        metadata = yaml.safe_load(frontmatter[1])
    except yaml.YAMLError as exc:
        raise AssertionError(yaml_error) from exc
    assert isinstance(metadata, dict), f"{path}: frontmatter must be a mapping"

    adr_id = metadata.get("id")
    assert isinstance(adr_id, str), f"{path}: id must be a 4-digit string"
    assert re.fullmatch(r"[0-9]{4}", adr_id), f"{path}: id must be a 4-digit string"
    assert document.name.startswith(f"{adr_id}-"), (
        f"{path}: filename must start with {adr_id}-"
    )

    status = metadata.get("status")
    assert isinstance(status, str), (
        f"{path}: status must be one of {sorted(ADR_STATUSES)}"
    )
    assert status in ADR_STATUSES, (
        f"{path}: status must be one of {sorted(ADR_STATUSES)}"
    )

    raw_date = metadata.get("date")
    date_error = f'{path}: date must be a string "YYYY-MM-DD"'
    assert isinstance(raw_date, str), date_error
    assert re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", raw_date), date_error
    try:
        date.fromisoformat(raw_date)
    except ValueError as exc:
        raise AssertionError(date_error) from exc

    prs = metadata.get("prs")
    prs_error = f"{path}: prs must be a non-empty list of positive integers"
    assert isinstance(prs, list), prs_error
    assert prs, prs_error
    assert all(
        isinstance(pr, int) and not isinstance(pr, bool) and pr > 0 for pr in prs
    ), prs_error

    return adr_id, metadata, frontmatter[2]


def check_adr_metadata(root: Path) -> None:
    """Validate YAML frontmatter and one-directional ADR relationship links."""
    records: dict[str, tuple[Path, dict[str, object], str]] = {}
    for document in sorted(find_adr_documents(root)):
        adr_id, metadata, body = parse_adr_record(document, root)
        assert adr_id not in records, (
            f"{document.relative_to(root)}: duplicate ADR id {adr_id}"
        )
        records[adr_id] = (document, metadata, body)

    for adr_id, (document, metadata, body) in records.items():
        path = document.relative_to(root)
        for disallowed_key in ADR_DISALLOWED_RELATIONSHIP_KEYS:
            assert disallowed_key not in metadata, (
                f"{path}: do not set {disallowed_key} in frontmatter; "
                "declare relationships only on the newer ADR"
            )
        for key in ADR_RELATIONSHIP_KEYS:
            if key not in metadata:
                continue
            targets = metadata[key]
            targets_error = f"{path}: {key} must be a list of ADR id strings"
            assert isinstance(targets, list), targets_error
            assert all(isinstance(target, str) for target in targets), targets_error
            for target_id in targets:
                assert target_id != adr_id, f"{path}: {key} cannot reference itself"
                assert target_id in records, (
                    f"{path}: {key} references unknown ADR {target_id}"
                )
                target_doc, _, target_body = records[target_id]
                assert f"({target_doc.name})" in body, (
                    f"{path}: missing clickable link to {target_doc.name}"
                )
                assert f"({document.name})" in target_body, (
                    f"{target_doc.relative_to(root)}: missing clickable link to "
                    f"{document.name}"
                )


def test_repository_adr_metadata() -> None:
    check_adr_metadata(Path(__file__).resolve().parents[1])


def test_adr_records_are_exempt_from_review_deadline_and_use_one_way_frontmatter(
    tmp_path: Path,
) -> None:
    metadata = '<!-- knowledge\nlast_checked: "2026-09-09T00:00:00Z"\n-->\n'
    (tmp_path / "AGENTS.md").write_text(
        metadata
        + "# Index\n[Architecture](ARCHITECTURE.md)\n[ADRs](docs/adr/README.md)\n",
        encoding="utf-8",
    )
    (tmp_path / "ARCHITECTURE.md").write_text(
        metadata + "# Architecture\n", encoding="utf-8"
    )
    adr_dir = tmp_path / "docs/adr"
    adr_dir.mkdir(parents=True)
    (adr_dir / "README.md").write_text(
        metadata + "# ADRs\n" + "[0001](0001-first.md)\n" + "[0002](0002-second.md)\n",
        encoding="utf-8",
    )
    (adr_dir / "0001-first.md").write_text(
        '---\nid: "0001"\nstatus: Accepted\ndate: "2026-01-01"\nprs: [1]\n'
        "---\n# ADR-0001\n> **Updated by:** [ADR-0002](0002-second.md)\n",
        encoding="utf-8",
    )
    (adr_dir / "0002-second.md").write_text(
        '---\nid: "0002"\nstatus: Accepted\ndate: "2026-02-01"\nprs: [2]\n'
        'updates: ["0001"]\n---\n# ADR-0002\n'
        "> **Updates:** [ADR-0001](0001-first.md)\n",
        encoding="utf-8",
    )

    check_document_reviews(tmp_path, datetime(2026, 9, 9, tzinfo=UTC))
    check_document_links(tmp_path)
    check_adr_metadata(tmp_path)

    (adr_dir / "0001-first.md").write_text(
        '---\nid: "0001"\nstatus: Accepted\ndate: "2026-01-01"\nprs: [1]\n'
        'updated_by: ["0002"]\n---\n# ADR-0001\n[ADR-0002](0002-second.md)\n',
        encoding="utf-8",
    )
    with pytest.raises(AssertionError, match=r"do not set updated_by in frontmatter"):
        check_adr_metadata(tmp_path)

    (adr_dir / "0001-first.md").write_text(
        '---\nid: "0001"\nstatus: Accepted\ndate: "2026-01-01"\nprs: [1]\n'
        "---\n# ADR-0001\n",
        encoding="utf-8",
    )
    with pytest.raises(
        AssertionError, match=r"missing clickable link to 0002-second.md"
    ):
        check_adr_metadata(tmp_path)
