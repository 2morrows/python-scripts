import argparse
import difflib
import json
import logging
import re
import shlex
import shutil
import subprocess
import sys
import time
from pathlib import Path


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run an ingest command and copy the resulting output file to a network share."
    )
    parser.add_argument(
        "--dbisql-exe",
        default=r"C:\Sybase\DBISQL\bin\dbisql.exe",
        help="Path to the dbisql executable.",
    )
    parser.add_argument(
        "--script",
        default=r"E:\Scheduled_Reports\CatErrors\caterror.sql",
        help="SQL script to execute.",
    )
    parser.add_argument(
        "--ingest-mode",
        choices=["dbisql", "custom"],
        default="dbisql",
        help=(
            "Ingest mode to run. 'dbisql' uses the built-in Sybase dbisql command; "
            "'custom' uses the --ingest-cmd template."
        ),
    )
    parser.add_argument(
        "--ingest-cmd",
        nargs="+",
        default=[
            r"{dbisql_exe}",
            "-jConnect",
            "-host",
            "{host}",
            "-port",
            "{port}",
            "-c",
            "uid={uid};pwd={pwd}",
            "{script}",
        ],
        help=(
            "Command template for the ingestion step. "
            "Use placeholders {dbisql_exe}, {host}, {port}, {uid}, {pwd}, and {script}."
        ),
    )
    parser.add_argument(
        "--ingest-cmd-file",
        help="Optional ingest command file that can include values and/or a command template.",
    )
    parser.add_argument(
        "--ingest-arg",
        help="Optional argument passed to the ingest command file for conditional logic.",
    )
    parser.add_argument(
        "--source",
        default=r"E:\Scheduled_Reports\CatErrors\caterrors.txt",
        help="Source file to copy.",
    )
    parser.add_argument(
        "--destination",
        default=r"\\dcl.lan\GlobalStorage\G\Collection_Services\Automated Tasks and Reports\CatErrors\caterrors.txt",
        help="Destination path on the network share.",
    )
    parser.add_argument(
        "--host",
        default="horizon.dcl.lan",
        help="Database host.",
    )
    parser.add_argument(
        "--port",
        default="2025",
        help="Database port.",
    )
    parser.add_argument(
        "--uid",
        default="sa",
        help="Database user ID.",
    )
    parser.add_argument(
        "--pwd",
        default="bbrd3rs",
        help="Database password.",
    )
    parser.add_argument(
        "--log-level",
        default="INFO",
        choices=["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"],
        help="Logging level.",
    )
    parser.add_argument(
        "--log-file",
        help="Optional file to write logs to. If omitted, logs go to the console.",
    )
    parser.add_argument(
        "--log-format",
        default="%(asctime)s %(levelname)s %(message)s",
        help="Optional log message format.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Show the commands without executing them.",
    )
    parser.add_argument(
        "--retries",
        type=int,
        default=3,
        help="Number of retries for failed operations.",
    )
    parser.add_argument(
        "--retry-delay",
        type=int,
        default=5,
        help="Seconds to wait between retry attempts.",
    )
    parser.add_argument(
        "--mapping-file",
        help=(
            "Optional mapping file used to transform output file values. "
            "Accepts JSON or key=value text format."
        ),
    )
    parser.add_argument(
        "--mapping-format",
        choices=["json", "kv"],
        help=(
            "Optional explicit mapping format for --mapping-file. "
            "If omitted, format is inferred from the file extension."
        ),
    )
    parser.add_argument(
        "--compare-file",
        help="Optional file to compare against the final output file.",
    )
    parser.add_argument(
        "--fail-on-diff",
        action="store_true",
        help="Exit with an error code if the output file differs from compare-file.",
    )
    return parser.parse_args()


def configure_logging(level: str, log_file: str | None, log_format: str) -> None:
    logging.basicConfig(
        level=getattr(logging, level),
        format=log_format,
        filename=log_file,
        filemode="a",
        force=True,
    )


def load_mapping_file(path: str, fmt: str | None = None) -> dict:
    if not path:
        return {}

    mapping_path = Path(path)
    if not mapping_path.exists():
        logging.warning("Mapping file does not exist: %s", mapping_path)
        return {}

    logging.info("Loading mapping file: %s", mapping_path)
    if fmt is None:
        fmt = "json" if mapping_path.suffix.lower() == ".json" else "kv"

    fmt = fmt.lower()
    if fmt == "json":
        with mapping_path.open("r", encoding="utf-8") as handle:
            return json.load(handle)
    if fmt == "kv":
        mapping = {}
        with mapping_path.open("r", encoding="utf-8") as handle:
            for line_number, line in enumerate(handle, start=1):
                stripped = line.strip()
                if not stripped or stripped.startswith("#"):
                    continue
                if "=" not in stripped:
                    raise ValueError(
                        f"Invalid mapping line {line_number} in {mapping_path}: {line.strip()}"
                    )
                key, value = stripped.split("=", 1)
                mapping[key.strip()] = value.strip()
        return mapping

    raise ValueError(
        f"Unsupported mapping format '{fmt}'. Use 'json' or 'kv'."
    )


def apply_mapping(text: str, mapping: dict) -> str:
    if not mapping:
        return text

    # Replace longer keys first to avoid partial collisions.
    for key in sorted(mapping, key=len, reverse=True):
        text = text.replace(key, mapping[key])
    return text


def compare_files(file_a: Path, file_b: Path) -> list[str]:
    logging.info("Comparing output file %s to %s", file_a, file_b)
    with file_a.open("r", encoding="utf-8", errors="replace") as handle_a:
        lines_a = handle_a.readlines()
    with file_b.open("r", encoding="utf-8", errors="replace") as handle_b:
        lines_b = handle_b.readlines()
    diff = list(difflib.unified_diff(
        lines_b,
        lines_a,
        fromfile=str(file_b),
        tofile=str(file_a),
        lineterm="",
    ))
    return diff


def strip_surrounding_quotes(value: str) -> str:
    if len(value) >= 2 and ((value[0] == value[-1] == '"') or (value[0] == value[-1] == "'")):
        return value[1:-1]
    return value


def split_command_tokens(line: str) -> list[str]:
    tokens = shlex.split(line, posix=False)
    return [strip_surrounding_quotes(token) for token in tokens]


def token_is_kv_pair(token: str) -> bool:
    if "=" not in token:
        return False
    name, _ = token.split("=", 1)
    return bool(re.match(r"^[A-Za-z_][A-Za-z0-9_]*$", name))


def parse_bool(value: str) -> bool:
    return str(value).strip().lower() in {"1", "true", "yes", "on"}


def apply_file_settings(args, file_vars: dict) -> None:
    if not file_vars:
        return

    bool_fields = {"dry_run", "fail_on_diff"}
    int_fields = {"retries", "retry_delay"}

    for key, value in file_vars.items():
        if key in bool_fields:
            setattr(args, key, parse_bool(value))
        elif key in int_fields:
            setattr(args, key, int(value))
        elif hasattr(args, key):
            setattr(args, key, value)
        else:
            logging.debug("Ignoring unsupported ingest file setting: %s", key)


def load_ingest_cmd_file(path: str) -> tuple[list[str], dict]:
    ingest_path = Path(path)
    logging.info("Loading ingest command template from file: %s", ingest_path)
    text = ingest_path.read_text(encoding="utf-8").strip()
    lines = [line.strip() for line in text.splitlines() if line.strip() and not line.strip().startswith("#")]
    if not lines:
        raise ValueError(f"Ingest command file {path} is empty.")

    kv_pattern = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*=.*$")
    values = {}
    command = []

    for line in lines:
        if kv_pattern.match(line):
            key, value = line.split("=", 1)
            key = key.strip()
            value = value.strip()
            value = strip_surrounding_quotes(value)
            if key == "command":
                # Special handling for command= line
                cmd_tokens = split_command_tokens(value)
                if cmd_tokens and all(token_is_kv_pair(token) for token in cmd_tokens):
                    logging.debug(
                        "Ingest command value is only key=value tokens; treating as file vars: %s",
                        cmd_tokens,
                    )
                    for token in cmd_tokens:
                        k, v = token.split("=", 1)
                        values[k] = strip_surrounding_quotes(v)
                else:
                    command.extend(cmd_tokens)
            else:
                values[key] = value
        else:
            command.extend(split_command_tokens(line))

    return command, values


def build_ingest_command(args, ingest_cmd_from_file=None, file_vars=None):
    context = {
        "dbisql_exe": args.dbisql_exe,
        "host": args.host,
        "port": args.port,
        "uid": args.uid,
        "pwd": args.pwd,
        "script": args.script,
        "source": getattr(args, "source", ""),
        "destination": getattr(args, "destination", ""),
        "mapping_file": getattr(args, "mapping_file", "") or "",
        "mapping_format": getattr(args, "mapping_format", "") or "",
        "compare_file": getattr(args, "compare_file", "") or "",
        "ingest_arg": getattr(args, "ingest_arg", "") or "",
    }
    if file_vars:
        context.update(file_vars)

    if ingest_cmd_from_file is not None:
        if ingest_cmd_from_file:
            if all(token_is_kv_pair(token) for token in ingest_cmd_from_file):
                logging.debug(
                    "Ingest command file appears to contain only key=value tokens; "
                    "treating as file variable settings."
                )
            else:
                return [arg.format(**context) for arg in ingest_cmd_from_file]
        if args.ingest_mode == "custom":
            return [arg.format(**context) for arg in args.ingest_cmd]
        return [
            context["dbisql_exe"],
            "-jConnect",
            "-host",
            context["host"],
            "-port",
            context["port"],
            "-c",
            f"uid={context['uid']};pwd={context['pwd']}",
            context["script"],
        ]

    if args.ingest_mode == "custom":
        return [arg.format(**context) for arg in args.ingest_cmd]

    return [
        args.dbisql_exe,
        "-jConnect",
        "-host",
        args.host,
        "-port",
        args.port,
        "-c",
        f"uid={args.uid};pwd={args.pwd}",
        args.script,
    ]


def retry_operation(action_name: str, retries: int, delay: int, func, *args, **kwargs):
    last_exception = None
    total_attempts = retries + 1
    for attempt in range(1, total_attempts + 1):
        try:
            logging.debug("Attempt %d/%d for %s", attempt, total_attempts, action_name)
            return func(*args, **kwargs)
        except Exception as exc:
            last_exception = exc
            logging.warning(
                "%s failed on attempt %d/%d: %s",
                action_name,
                attempt,
                total_attempts,
                exc,
            )
            if attempt < total_attempts:
                logging.info("Waiting %d seconds before retrying %s.", delay, action_name)
                time.sleep(delay)
    logging.error("%s failed after %d attempts.", action_name, total_attempts)
    raise last_exception


def resolve_executable_path(executable: str) -> str:
    logging.debug("Resolving executable: %r", executable)
    executable_path = Path(executable)
    if executable_path.is_absolute():
        logging.debug("Executable is absolute path: %s", executable_path)
        if executable_path.exists():
            logging.debug("Executable exists: %s", executable_path)
            return str(executable_path)
        for ext in [".exe", ".bat", ".cmd"]:
            candidate = executable_path.with_suffix(ext)
            if candidate.exists():
                logging.debug("Resolved executable %s to %s", executable, candidate)
                return str(candidate)
        raise FileNotFoundError(
            f"Ingest executable not found: {executable}. "
            f"Checked absolute path and tried .exe/.bat/.cmd extensions."
        )

    resolved = shutil.which(executable)
    logging.debug("Which resolved %r to %r", executable, resolved)
    if resolved:
        return resolved

    raise FileNotFoundError(
        f"Ingest executable not found on PATH: {executable}. "
        f"Ensure the command is correct or provide an absolute path with --dbisql-exe."
    )


def run_ingest(command: list[str], dry_run: bool) -> None:
    logging.info("Executing ingest command: %s", " ".join(command))
    logging.debug("Command list before resolution: %r", command)
    if dry_run:
        logging.info("Dry run enabled; ingest command not executed.")
        return

    command[0] = resolve_executable_path(command[0])
    logging.debug("Resolved executable command[0]: %r", command[0])
    subprocess.run(command, check=True)
    logging.info("Ingest command completed successfully.")


def run_dbisql(dbisql_exe: str, script_path: str, host: str, port: str, uid: str, pwd: str, dry_run: bool) -> None:
    command = [
        dbisql_exe,
        "-jConnect",
        "-host",
        host,
        "-port",
        port,
        "-c",
        f"uid={uid};pwd={pwd}",
        script_path,
    ]
    return run_ingest(command, dry_run)


def copy_output_file(source: Path, destination: Path, mapping: dict, dry_run: bool) -> None:
    logging.info("Copying file from %s to %s", source, destination)
    if dry_run:
        logging.info("Dry run enabled; copy not executed.")
        return

    content = source.read_text(encoding="utf-8", errors="replace")
    content = apply_mapping(content, mapping)

    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_text(content, encoding="utf-8")
    logging.info("File copied successfully.")


def validate_required_files(args) -> None:
    missing = []
    source_path = Path(args.source)
    if not source_path.exists():
        missing.append(f"Source file does not exist: {source_path}")

    if args.compare_file:
        compare_path = Path(args.compare_file)
        if not compare_path.exists():
            missing.append(f"Compare file does not exist: {compare_path}")

    if missing:
        raise FileNotFoundError("; ".join(missing))


def main() -> None:
    args = parse_args()

    configure_logging(args.log_level, args.log_file, args.log_format)

    ingest_cmd = None
    file_vars = {}
    if args.ingest_cmd_file:
        ingest_cmd, file_vars = load_ingest_cmd_file(args.ingest_cmd_file)
        logging.debug("Parsed ingest file: ingest_cmd=%s file_vars=%s", ingest_cmd, file_vars)
        apply_file_settings(args, file_vars)

    validate_required_files(args)

    try:

        ingest_cmd = build_ingest_command(args, ingest_cmd, file_vars)
        mapping = load_mapping_file(args.mapping_file, args.mapping_format) if args.mapping_file else {}

        retry_operation(
            "ingest command",
            args.retries,
            args.retry_delay,
            run_ingest,
            ingest_cmd,
            args.dry_run,
        )

        retry_operation(
            "file copy",
            args.retries,
            args.retry_delay,
            copy_output_file,
            Path(args.source),
            Path(args.destination),
            mapping,
            args.dry_run,
        )

        if args.compare_file:
            comparison = compare_files(Path(args.destination), Path(args.compare_file))
            if comparison:
                logging.warning("Output file differs from compare file. Differences follow:")
                for line in comparison:
                    logging.warning(line)
                if args.fail_on_diff:
                    raise RuntimeError("Output file differs from compare file.")
            else:
                logging.info("Output file matches compare file.")
    except Exception as exc:
        logging.exception("Operation failed.")
        sys.exit(1)


if __name__ == "__main__":
    main()
