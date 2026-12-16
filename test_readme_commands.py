"""The commands in the READMEs must keep working as the scripts change.

For every `python3 <script>.py ...` command in a README (in a shell code block or in backticks) this checks that
the script exists where the README says to run it and that every `--flag` the command uses is one the script's
`--help` lists. It cannot check the values (hosts, directories) or run the commands; it catches the common drift,
a renamed or removed option or a moved script.

Run from the repository root (run_tests.sh does):  python3 -B -m unittest test_readme_commands
"""
import os
import re
import subprocess
import sys
import tempfile
import unittest

ROOT = os.path.dirname(os.path.abspath(__file__))
FOLDERS = ("common", "synthetic", "snowflake_load")
# README -> the folders its commands may be run from. The root README mentions commands of every folder in
# prose ("from synthetic/ it is run as ..."), so a command there is accepted if it resolves from any of them.
READMES = {
    "README.md": ("",) + FOLDERS,
    "synthetic/README.md": ("synthetic",),
    "snowflake_load/README.md": ("snowflake_load",),
}
_help_cache = {}


def flags_of(script, folder):
    """(exit code, set of --flags) of `python3 script --help` run from folder."""
    key = (folder, script)
    if key not in _help_cache:
        done = subprocess.run([sys.executable, "-B", script, "--help"], cwd=os.path.join(ROOT, folder),
                              capture_output=True, text=True)
        _help_cache[key] = (done.returncode, set(re.findall(r"--[a-z][a-z0-9-]*", done.stdout + done.stderr)))
    return _help_cache[key]


def commands_in(text):
    """(line number, command) for the shell code blocks (continuation lines joined, comments dropped) and
    for the inline `...python3 ...` spans of a README."""
    found, in_shell, in_other, buf, start = [], False, False, "", 0
    for number, line in enumerate(text.split("\n"), 1):
        fence = re.match(r"```(\w*)", line)
        if fence:
            if in_shell or in_other:
                in_shell = in_other = False
                buf = ""
            else:
                in_shell = fence.group(1) in ("", "bash", "sh", "shell")
                in_other = not in_shell
            continue
        if in_shell:
            stripped = re.sub(r"\s+#.*$", "", line).rstrip()
            if not buf:
                start = number
            if stripped.endswith("\\"):
                buf += stripped[:-1] + " "
                continue
            buf += stripped
            if buf.strip():
                found.append((start, buf.strip()))
            buf = ""
        elif not in_other:
            for span in re.finditer(r"`([^`]*python3 [^`]*)`", line):
                found.append((number, span.group(1)))
    return found


def problems_in(text, folders, label="README"):
    """Problems found in the commands of one README: a missing script or a flag the script does not have."""
    problems = []
    cwd_override = None
    for number, command in commands_in(text):
        match = re.match(r"cd (\S+)\s*&&\s*(.*)", command)
        if match:
            cwd_override, command = match.group(1), match.group(2)
        elif re.fullmatch(r"cd \S+", command):
            cwd_override = command.split()[1]
            continue
        script = re.search(r"python3 (?:-[A-Za-z]+ )*(\S+\.py)(.*)", command)
        if not script:
            continue
        path, rest = script.group(1), script.group(2)
        candidates = (cwd_override,) if cwd_override else folders
        folder = next((f for f in candidates if os.path.isfile(os.path.join(ROOT, f, path))), None)
        where = f"{label}:{number}"
        if folder is None:
            problems.append(f"{where}: {path} is not found from {' or '.join(c or '.' for c in candidates)}")
            continue
        code, known = flags_of(path, folder)
        if code != 0:
            problems.append(f"{where}: `python3 {path} --help` exits {code} from {folder or '.'}")
            continue
        problems += [f"{where}: {path} has no option {flag}" for flag in re.findall(r"(--[a-z][a-z0-9-]*)", rest)
                     if flag not in known]
    return problems


class TestTheChecker(unittest.TestCase):
    def test_a_correct_command_passes(self):
        text = "```\ncd synthetic\npython3 generate_data.py --rows 10 --profile snowflake_profile.json\n```\n"
        self.assertEqual(problems_in(text, ("synthetic",)), [])

    def test_an_unknown_option_is_reported(self):
        text = "```\npython3 generate_data.py --rows 10 --no-such-option\n```\n"
        self.assertEqual(problems_in(text, ("synthetic",)),
                         ["README:2: generate_data.py has no option --no-such-option"])

    def test_a_script_in_the_wrong_folder_is_reported(self):
        text = "```\ncd snowflake_load\npython3 generate_data.py --rows 10\n```\n"
        self.assertEqual(problems_in(text, ("snowflake_load",)),
                         ["README:3: generate_data.py is not found from snowflake_load"])

    def test_continuation_lines_and_inline_commands_are_read(self):
        text = ("```\ncd common\npython3 load_clickhouse.py --host h \\\n    --bogus x   # a comment\n```\n"
                "and inline: `python3 ../common/load_clickhouse.py --user u`\n")
        self.assertEqual(problems_in(text, ("common",)), ["README:3: load_clickhouse.py has no option --bogus"])

    def test_sql_blocks_are_not_read_as_commands(self):
        text = "```sql\npython3 nothing.py --not-a-command\n```\n"
        self.assertEqual(problems_in(text, ("synthetic",)), [])


class TestTheRealReadmes(unittest.TestCase):
    def test_every_documented_command_exists(self):
        checked = 0
        for readme, folders in READMES.items():
            with open(os.path.join(ROOT, readme), encoding="utf-8") as f:
                text = f.read()
            with self.subTest(readme=readme):
                self.assertEqual(problems_in(text, folders, readme), [])
            checked += len(commands_in(text))
        self.assertGreater(checked, 10, "the READMEs hold far fewer commands than expected; was the parser broken?")

    def test_the_test_runner_the_readme_names_exists(self):
        self.assertTrue(os.access(os.path.join(ROOT, "run_tests.sh"), os.X_OK))


if __name__ == "__main__":
    unittest.main()
