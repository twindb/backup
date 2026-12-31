"""Check that the examples in the docs and in support/ work as they are written."""

import configparser
import itertools
import re
import shlex
import textwrap
from pathlib import Path

import mock
import pytest
from click.testing import CliRunner

from twindb_backup import INTERVALS
from twindb_backup.cli import main
from twindb_backup.configuration import TwinDBBackupConfig

SOURCE_DIR = Path(__file__).resolve().parents[2]
SUPPORT_CONFIG = SOURCE_DIR / "support/twindb-backup.cfg"
SUPPORT_CRON = SOURCE_DIR / "support/twindb-backup.cron"
USAGE = SOURCE_DIR / "docs/usage.rst"
COMMANDS = SOURCE_DIR / "docs/commands.rst"

CODE_BLOCK = re.compile(r"^( *)\.\. code-block:: (\S+)\n((?:\1 +\S.*\n|[ \t]*\n)+)", re.MULTILINE)
# A line of a crontab that runs the tool, whether its schedule is right or not.
CRON_JOB = re.compile(r"^(@\w+|[\d*/,-]+)\s.*\btwindb-backup\b", re.MULTILINE)
CRON_NICKNAMES = {"@reboot", "@yearly", "@annually", "@monthly", "@weekly", "@daily", "@midnight", "@hourly"}
# minute, hour, day of month, month and day of week
CRON_FIELDS = ((0, 59), (0, 23), (1, 31), (1, 12), (0, 7))


def code_blocks(path):
    """Return the language and the code of each example in a document, with a name for the test's ID."""
    text = path.read_text(encoding="utf-8")
    blocks = []
    for match in CODE_BLOCK.finditer(text):
        line = text.count("\n", 0, match.start()) + 1
        code = re.sub(r"\A(?: *:[\w-]+:.*\n)+", "", match[3])
        blocks.append((f"{path.name}:{line}", match[2], textwrap.dedent(code).strip("\n") + "\n"))
    # An example that the expression above misses would be one that nobody checks.
    assert len(blocks) == text.count(".. code-block::"), path
    return blocks


BLOCKS = [
    block for path in [SOURCE_DIR / "README.rst", *sorted(USAGE.parent.glob("*.rst"))] for block in code_blocks(path)
]


def uncommented(text):
    """Turn each option and section that is commented out in a configuration into a real one."""
    return re.sub(r"^# ?(?=\[\w+\]$|\w+ ?=)", "", text, flags=re.MULTILINE)


CONFIGS = [
    pytest.param(SUPPORT_CONFIG.read_text(encoding="utf-8"), id=SUPPORT_CONFIG.name),
    pytest.param(uncommented(SUPPORT_CONFIG.read_text(encoding="utf-8")), id=f"{SUPPORT_CONFIG.name}, uncommented"),
    *(pytest.param(code, id=name) for name, language, code in BLOCKS if language == "ini"),
]
CRONTABS = [
    pytest.param(SUPPORT_CRON.read_text(encoding="utf-8"), id=SUPPORT_CRON.name),
    *(pytest.param(code, id=name) for name, language, code in BLOCKS if language != "ini" and CRON_JOB.search(code)),
]
COMMAND_LINES = [
    pytest.param(line, id=f"{name} {line[:40]}")
    for name, language, code in BLOCKS
    if language == "console"
    for line in re.sub(r" \\\n *", " ", code).splitlines()
    if line.startswith("twindb-backup ")
]


def parse(text):
    """Read a configuration without the interpolation, as it is written."""
    parser = configparser.RawConfigParser()
    parser.read_string(text)
    return parser


def is_complete(parser):
    """Tell a whole configuration from an example of one or two sections."""
    return parser.has_section("source") and parser.has_section("destination")


@pytest.fixture(name="load")
def fixture_load(tmp_path, monkeypatch):
    """Return a function that gives everything that the tool gets from a configuration."""
    # These would connect to something. What they are called with is what the tool has read.
    for name in ("Ssh", "S3", "GCS", "AZ", "DataDogExporter", "StatsdExporter"):
        monkeypatch.setattr(f"twindb_backup.configuration.{name}", lambda *args, _name=name, **kw: (_name, args, kw))

    def load_config(parser):
        path = tmp_path / "twindb-backup.cfg"
        with path.open("w", encoding="utf-8") as file:
            parser.write(file)
        config = TwinDBBackupConfig(config_file=str(path))
        sections = [getattr(config, name) for name in ("ssh", "s3", "gcs", "az", "mysql", "compression", "gpg")]
        return (
            [section and vars(section) for section in sections],
            (config.backup_dirs, config.backup_mysql, config.tar_options, config.keep_local_path),
            (config.run_intervals, config.retention, config.retention_local),
            (config.destination(), config.exporter),
        )

    return load_config


def gives_the_same(load, example, loaded):
    """Check that the tool gets the same from a configuration with one other value."""
    try:
        return load(example) == loaded
    except Exception:  # pylint: disable=broad-exception-caught
        # The tool did read the value, and refuses it.
        return False


@pytest.mark.parametrize("text", CONFIGS)
def test_tool_reads_every_option(text, load):
    """A value that nothing depends on belongs to an option that the tool doesn't have."""
    example = parse(text)
    assert example.sections()
    options = [(section, option) for section in example.sections() for option in example.options(section)]
    if not is_complete(example):
        # An example of one section shows a part of the file that the package installs.
        rest = parse(SUPPORT_CONFIG.read_text(encoding="utf-8"))
        example.read_dict({name: rest[name] for name in rest.sections() if not example.has_section(name)})

    loaded = load(example)

    unread = []
    for section, option in options:
        value = example[section][option]
        example[section][option] = "something else"
        if gives_the_same(load, example, loaded):
            unread.append(f"[{section}] {option}")
        example[section][option] = value
    assert not unread


@pytest.mark.parametrize("text", CONFIGS)
def test_no_comment_in_a_value(text):
    """The tool has no comments at the end of a line: they become a part of the value."""
    example = parse(text)
    values = [value for section in example.sections() for value in example[section].values()]
    assert not [value for value in values if re.search(r"(^|\s)[#;]", value)]


@pytest.mark.parametrize("text", CONFIGS)
def test_whole_config_no_warning(text, load):
    """Each warning is a mail from cron, also after a backup that succeeds."""
    example = parse(text)
    if not is_complete(example):
        pytest.skip("an example of one section")
    with mock.patch("twindb_backup.configuration.LOG") as log:
        load(example)
    assert not log.method_calls


def is_cron_field(field, lowest, highest):
    """Check one of the five fields of a schedule: numbers, ranges, lists and steps."""
    for part in field.split(","):
        match = re.fullmatch(r"(?:\*|(\d+)(?:-(\d+))?)(?:/([1-9]\d*))?", part)
        if not match:
            return False
        first = int(match[1] or lowest)
        last = int(match[2] or match[1] or highest)
        if not lowest <= first <= last <= highest:
            return False
    return True


def parse_job(line):
    """Split a line of /etc/cron.d into its schedule, user and command as cron does, or return None."""
    if line.startswith("@"):
        schedule, *job = line.split(None, 2)
        valid = schedule in CRON_NICKNAMES
    else:
        parts = line.split(None, 6)
        fields, job = parts[:5], parts[5:]
        schedule = " ".join(fields)
        valid = len(fields) == 5 and all(is_cron_field(field, *limits) for field, limits in zip(fields, CRON_FIELDS))
    if not valid or len(job) != 2 or not re.fullmatch(r"[a-z_][a-z0-9_-]*", job[0]):
        return None
    return schedule, *job


@pytest.mark.parametrize(
    "line, job",
    [
        ("@daily root twindb-backup ls", ("@daily", "root", "twindb-backup ls")),
        ("*/5 * * * *  root twindb-backup ls", ("*/5 * * * *", "root", "twindb-backup ls")),
        ("0,30 1-5 1 1 7 root true", ("0,30 1-5 1 1 7", "root", "true")),
        ("*/5      root twindb-backup backup --binlogs-only hourly", None),
        ("60 * * * * root true", None),
        ("* * * * * twindb-backup", None),
        ("@sometimes root true", None),
    ],
)
def test_parse_job(line, job):
    """The tests of the examples below are only as good as this."""
    assert parse_job(line) == job


@pytest.fixture(name="run")
def fixture_run(monkeypatch):
    """Return a function that parses a command line as the tool does, and runs nothing."""

    def stub(command):
        monkeypatch.setattr(command, "callback", lambda **_: None)
        for subcommand in getattr(command, "commands", {}).values():
            stub(subcommand)

    stub(main)
    return lambda args: CliRunner().invoke(main, args)


def check_command(command, run):
    """Check that the tool's command line accepts a command, up to a pipe or a redirection."""
    words = shlex.shlex(command, posix=True, punctuation_chars=True)
    words.whitespace_split = True
    program, *args = itertools.takewhile(lambda word: not set(word) <= set("();<>|&"), words)
    if program == "flock":
        option, _, program, *args = args
        assert option == "-n", "without -n, flock waits for the lock too"
    assert program == "twindb-backup"
    result = run(args)
    assert result.exit_code == 0, result.output


@pytest.mark.parametrize("text", CRONTABS)
def test_cron_accepts_every_line(text, run):
    """One line that cron doesn't understand makes it ignore the whole file."""
    lines = [line for line in text.splitlines() if line and not line.startswith("#")]
    jobs = [line for line in lines if not re.match(r"\w+ ?=", line)]
    assert jobs
    for line in jobs:
        job = parse_job(line)
        assert job, f"cron refuses '{line}'"
        check_command(job[2], run)


@pytest.mark.parametrize("command", COMMAND_LINES)
def test_tool_accepts_the_command(command, run):
    """Each command has the arguments and the options that the tool knows."""
    check_command(command, run)


def test_docs_have_the_examples():
    """The tests above find the examples that the docs are known to have."""
    usage = [(language, code) for name, language, code in BLOCKS if name.startswith(USAGE.name)]
    sections = {section for language, code in usage if language == "ini" for section in parse(code).sections()}
    assert sections >= {"source", "destination", "compression", "s3", "az", "gcs", "ssh", "mysql", "gpg", "export"}
    assert sections >= {"retention", "retention_local", "intervals"}
    assert sum(1 for language, code in usage if language != "ini" and CRON_JOB.search(code)) >= 3
    assert COMMAND_LINES


def documented_commands(command=main, name=""):
    """Return each command that does something, by its name on the command line."""
    if not hasattr(command, "commands"):
        return {name: command}
    return {
        key: value
        for subname, subcommand in command.commands.items()
        for key, value in documented_commands(subcommand, f"{name} {subname}".strip()).items()
    }


def test_reference_is_complete():
    """docs/commands.rst describes what the tool has, and nothing else."""
    general, *rest = re.split(r"^``([a-z ]+)``\n~+\n", COMMANDS.read_text(encoding="utf-8"), flags=re.MULTILINE)
    sections = {"": general, **dict(zip(rest[::2], rest[1::2]))}
    commands = {"": main, **documented_commands()}
    assert sorted(sections) == sorted(commands)
    for name, command in commands.items():
        options = {option for param in command.params for option in param.opts if option.startswith("--")}
        documented = set(re.findall(r"^``(--[a-z-]+)", sections[name], re.MULTILINE))
        assert documented - {"--help"} == options, name


def test_destinations_in_comment():
    """The comment on backup_destination has each destination that the tool knows."""
    comment = re.search(r"^# (.*)\nbackup_destination=", SUPPORT_CONFIG.read_text(encoding="utf-8"), re.MULTILINE)[1]
    assert {"ssh", "s3", "az", "gcs"} <= set(re.findall(r"\w+", comment))


def test_deep_archive_limits():
    """Each limit that is left out is a warning in every run."""
    text = USAGE.read_text(encoding="utf-8").partition("\nKeep every monthly backup in Glacier Deep Archive\n")[2]
    example = parse(textwrap.dedent(CODE_BLOCK.search(text)[3]))
    for section in ("retention", "retention_local"):
        assert set(example[section]) == {f"{interval}_copies" for interval in INTERVALS}
