"""Запуск общих сценариев библиотеки против тестового сервера (`stub.py`).

Команда: `python3 -I conformance/run_conformance.py <язык> [--extended] [имя сценария ...]`.
Язык: python, javascript, php, go, csharp. Код возврата 0 - все сценарии прошли, 1 - есть расхождения,
2 - нет среды языка (php, go, dotnet, node не найдены) или неверная команда.

Среда языка ищется в переменных `VUB_TEST_NODE`, `VUB_TEST_PHP`, `VUB_TEST_GO`, `VUB_TEST_DOTNET`, затем в `PATH`.
Режим `--extended` добавляет передачу файла 256 МиБ (пик памяти) и длинную череду файлов (рост кучи;
Python и JavaScript).
"""

from __future__ import annotations

import hashlib
import itertools
import json
import os
import shlex
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any, cast

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
sys.dont_write_bytecode = True
sys.path.insert(0, str(HERE))

from stub import READY, Stub  # noqa: E402 - путь к тестовому серверу добавлен строкой выше

LANGS = ("python", "javascript", "php", "go", "csharp")
DEFAULT_CLIENT: dict[str, Any] = {"main": {"key": "vub_test_key", "project": 1042}}
MIB = 1 << 20
BIG = 256 * MIB
PEAK_LIMIT_MIB = 170
MANY = int(os.environ.get("VUB_TEST_MANY", "4000"))
_ENV_NAMES = {"javascript": "VUB_TEST_NODE", "php": "VUB_TEST_PHP", "go": "VUB_TEST_GO", "csharp": "VUB_TEST_DOTNET"}
_PROGRAMS = {"javascript": "node", "php": "php", "go": "go", "csharp": "dotnet"}


class NoToolchainError(Exception):
    """Нет среды языка."""


def load() -> dict[str, Any]:
    result: dict[str, Any] = json.loads((HERE / "scenarios.json").read_text(encoding="utf-8"))
    return result


def find(lang: str) -> list[str] | None:
    """Команда среды языка или `None`."""
    if lang == "python":
        return [sys.executable]
    name = _ENV_NAMES[lang]
    if os.environ.get(name):
        return shlex.split(os.environ[name])
    found = shutil.which(_PROGRAMS[lang])
    return [found] if found else None


def clean_env(home: Path) -> dict[str, str]:
    """Окружение без прокси и без ключей реального API; кэши сборки - во временной папке."""
    env = {k: v for k, v in os.environ.items() if not k.lower().endswith("_proxy")}
    for name in ("VUB_KEY", "VUB_API_URL", "VUB_PROJECT"):
        env.pop(name, None)
    env.update(
        GOCACHE=str(home / "gocache"),
        GOPATH=str(home / "gopath"),
        GOFLAGS="-mod=mod",
        GOTOOLCHAIN="local",
        GOPROXY="off",
        DOTNET_CLI_HOME=str(home / "dotnet"),
        NUGET_PACKAGES=str(home / "nuget"),
        DOTNET_NOLOGO="1",
        DOTNET_CLI_TELEMETRY_OPTOUT="1",
        DOTNET_SYSTEM_GLOBALIZATION_INVARIANT="1",
        PYTHONDONTWRITEBYTECODE="1",
    )
    return env


def build(lang: str, out: Path, env: dict[str, str]) -> list[str]:
    """Команда запуска ведущей программы; Go и C# собираются."""
    cmd = find(lang)
    if cmd is None:
        raise NoToolchainError(lang)
    if lang == "python":
        return [*cmd, "-I", "-B", str(HERE / "driver.py")]
    if lang == "javascript":
        return [*cmd, str(HERE / "driver.mjs")]
    if lang == "php":
        return [*cmd, str(HERE / "driver.php")]
    if lang == "go":
        binary = out / "vubdriver"
        done = subprocess.run(
            [*cmd, "build", "-o", str(binary), "./conformance"],
            cwd=ROOT, env=env, capture_output=True, text=True, timeout=600, check=False,
        )  # fmt: skip
        if done.returncode != 0:
            raise RuntimeError(done.stdout + done.stderr)
        return [str(binary)]
    done = subprocess.run(
        [*cmd, "build", str(HERE / "Vub.Video.Conformance.csproj"), "-c", "Release", "-o", str(out / "cs"),
         "--nologo", "-v", "q"],
        cwd=ROOT, env=env, capture_output=True, text=True, timeout=900, check=False,
    )  # fmt: skip
    if done.returncode != 0:
        raise RuntimeError(done.stdout + done.stderr)
    return [*cmd, str(out / "cs" / "Vub.Video.Conformance.dll")]


def _fill(value: object, base: str) -> Any:  # noqa: ANN401 - разобранный JSON
    if isinstance(value, str):
        return value.replace("{base}", base)
    if isinstance(value, list):
        return [_fill(item, base) for item in cast("list[Any]", value)]
    if isinstance(value, dict):
        return {key: _fill(item, base) for key, item in cast("dict[str, Any]", value).items()}
    return value


def _subset(expected: object, actual: object, where: str = "") -> list[str]:
    """Расхождения: в `actual` есть всё из `expected` (лишние поля допустимы)."""
    if isinstance(expected, dict):
        if not isinstance(actual, dict):
            return [f"{where}: ожидался объект, пришло {actual!r}"]
        want_map = cast("dict[str, Any]", expected)
        have_map = cast("dict[str, Any]", actual)
        found: list[str] = []
        for key, item in want_map.items():
            if key not in have_map:
                found.append(f"{where}.{key}: поля нет")
            else:
                found.extend(_subset(item, have_map[key], f"{where}.{key}"))
        return found
    if isinstance(expected, list):
        want_list = cast("list[Any]", expected)
        if not isinstance(actual, list) or len(cast("list[Any]", actual)) != len(want_list):
            return [f"{where}: ожидался список {expected!r}, пришло {actual!r}"]
        pairs = zip(want_list, cast("list[Any]", actual), strict=True)
        return [problem for pair in pairs for problem in _subset(pair[0], pair[1], where)]
    if expected == "@ready":
        expected = hashlib.sha256(READY).hexdigest()
    numbers = (int, float)
    same = expected == actual or (
        isinstance(expected, numbers) and isinstance(actual, numbers) and abs(expected - actual) < 1e-9
    )
    return [] if same else [f"{where}: ожидалось {expected!r}, пришло {actual!r}"]


def make_files(folder: Path, files: dict[str, int]) -> None:
    for name, size in files.items():
        target = folder / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes((hashlib.sha256(name.encode()).digest() * (size // 32 + 1))[:size])


def _expand(ops: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Длинный список номеров заданий собирается здесь: в описании стоит только число."""
    out: list[dict[str, Any]] = []
    for op in ops:
        op = dict(op)
        if "tasks_count" in op:
            count = int(op.pop("tasks_count"))
            op["tasks"] = [("x" if i == 7 else "t") + str(i) for i in range(count)]
        out.append(op)
    return out


def run_driver(
    command: list[str], env: dict[str, str], stub: Stub, folder: Path, scenario: dict[str, Any], timeout: int = 180
) -> dict[str, Any]:
    spec = {
        "base_url": stub.base,
        "workdir": str(folder),
        "clients": scenario.get("clients", DEFAULT_CLIENT),
        "options": scenario.get("options", {}),
        "ops": _expand(scenario["ops"]),
    }
    path = folder / "scenario.json"
    path.write_text(json.dumps(spec), encoding="utf-8")
    extra = {k: str(v) for k, v in scenario.get("env", {}).items()}
    done = subprocess.run(
        [*command, str(path)], cwd=folder, env={**env, **extra}, capture_output=True, text=True,
        timeout=timeout, check=False,
    )  # fmt: skip
    if done.returncode != 0:
        message = f"код {done.returncode}\n{done.stdout}\n{done.stderr}"
        raise RuntimeError(message)
    try:
        out: dict[str, Any] = json.loads(done.stdout.strip().splitlines()[-1])
    except (ValueError, IndexError) as failure:
        message = f"вывод не JSON: {done.stdout!r} {done.stderr!r}"
        raise RuntimeError(message) from failure
    return out


def _summary(items: list[dict[str, Any]]) -> dict[str, Any]:
    errors: dict[str, int] = {}
    for item in items:
        if item.get("error"):
            errors[item["error"]] = errors.get(item["error"], 0) + 1
    return {"count": len(items), "cancelled": sum(1 for i in items if i.get("state") == "cancelled"), "errors": errors}


def check_forbidden(doc: dict[str, Any], stub: Stub) -> list[str]:
    """Нет значений о файле, нет ключа повтора, у передачи в хранилище нет лишних заголовков."""
    forbidden = doc["forbidden"]
    problems: list[str] = []
    for request in stub.requests:
        problems.extend(
            f"{request.label}: заголовок {name}"
            for name in request.headers
            if any(word in name for word in forbidden["header_words"])
        )
        if request.method == "PUT":
            if "content-type" in request.headers:
                problems.append(f"{request.label}: тип содержимого в передаче файла")
            if "authorization" in request.headers:
                problems.append(f"{request.label}: ключ ушёл в хранилище")
        body: Any = request.body
        if isinstance(body, dict):
            keys = {str(key) for key in cast("dict[Any, Any]", body)}
            if keys & set(forbidden["body_keys"]):
                problems.append(f"{request.label}: {sorted(keys)}")
            if request.label == "POST /uploads" and not keys <= set(forbidden["upload_body_keys_allowed"]):
                problems.append(f"POST /uploads: лишние поля {sorted(keys)}")
        if request.path.endswith("/confirm") and request.length != 0:
            problems.append("у подтверждения есть тело")
    if stub.not_scripted:
        problems.append(f"запросы вне сценария: {stub.not_scripted}")
    return problems


def check(scenario: dict[str, Any], stub: Stub, out: dict[str, Any], folder: Path) -> list[str]:  # noqa: C901
    expect = scenario["expect"]
    problems: list[str] = []
    results = out["results"]
    if len(results) != len(expect["results"]):
        return [f"число результатов {len(results)} вместо {len(expect['results'])}: {results}"]
    for index, (want, got) in enumerate(zip(expect["results"], results, strict=True)):
        want = _fill(want, stub.base)
        if bool(got["ok"]) != bool(want["ok"]):
            problems.append(f"операция {index}: {got}")
            continue
        if scenario["ops"][index]["op"] == "cancel_many" and got["ok"]:
            got = {**got, "value": _summary(got["value"]["items"])}
        problems += _subset(want.get("value") or want.get("error"), got.get("value") or got.get("error"), f"[{index}]")
    routes = [request.label for request in stub.requests]
    if "routes" in expect and routes != expect["routes"]:
        problems.append(f"запросы: {routes}")
    for label, count in expect.get("count", {}).items():
        if routes.count(label) != count:
            problems.append(f"{label}: {routes.count(label)} вместо {count}")
    for label, gap in expect.get("min_gap", {}).items():  # пауза между соседними запросами одного вида
        times = [request.at for request in stub.requests if request.label == label]
        gaps = [later - earlier for earlier, later in itertools.pairwise(times)]
        if not gaps or min(gaps) < gap - 0.02:
            problems.append(f"{label}: паузы {gaps}, нужно не меньше {gap}")
    events = out.get("events", [])
    short = [[e[0], e[1], e[2]] for e in events]
    if "events" in expect and short != expect["events"]:
        problems.append(f"ход выполнения: {short}")
    problems += [f"в ходе нет {want}: {short}" for want in expect.get("events_include", []) if want not in short]
    for state, text in expect.get("text_of", {}).items():
        texts = {e[3] for e in events if e[1] == state}
        if texts != {text}:
            problems.append(f"текст {state}: {texts}")
    if "auth" in expect:
        auth = [request.headers.get("authorization", "-") for request in stub.requests]
        if auth != expect["auth"]:
            problems.append(f"ключи в запросах: {auth}")
    if "upload_body" in expect:
        body = next(r.body for r in stub.requests if r.label == "POST /uploads")
        problems += _subset(expect["upload_body"], body, "uploads")
    if "upload_projects" in expect:
        projects = [r.body["project"] for r in stub.requests if r.label == "POST /uploads"]
        if projects != expect["upload_projects"]:
            problems.append(f"проекты: {projects}")
    if expect.get("last_put_whole_file"):
        last = [r for r in stub.requests if r.method == "PUT"][-1]
        size = (folder / next(iter(scenario["files"]))).stat().st_size
        if last.length != size:
            problems.append(f"последняя передача {last.length} из {size}")
    if "batch_sizes" in expect:
        sizes = [len(r.body["tasks"]) for r in stub.requests if r.label == "POST /tasks/cancel"]
        if sizes != expect["batch_sizes"]:
            problems.append(f"пачки отмены: {sizes}")
    if "refused_per_window_at_most" in expect:  # впрок не больше окна одновременных
        refused = stub.max_refused
        if not 0 < refused <= expect["refused_per_window_at_most"]:
            problems.append(f"отказано в окне: {refused}")
    if "max_open_at_most" in expect and stub.max_open > expect["max_open_at_most"]:
        problems.append(f"одновременно {stub.max_open}")
    return problems


def run_scenario(
    doc: dict[str, Any], scenario: dict[str, Any], command: list[str], env: dict[str, str]
) -> list[str]:
    """Один сценарий; возвращает список расхождений (пустой - прошёл)."""
    stub = Stub(scenario["server"], doc["fixtures"])
    try:
        with tempfile.TemporaryDirectory(prefix="vub-conf-") as tmp:
            folder = Path(tmp)
            make_files(folder, scenario.get("files", {}))
            for closed in scenario.get("unreadable", []):
                (folder / closed).chmod(0)
                if os.access(folder / closed, os.R_OK):
                    sys.stdout.write("     под этим пользователем файл без права чтения читается: проверка пропущена\n")
                    return []
            try:
                out = run_driver(command, env, stub, folder, scenario)
            except RuntimeError as failure:
                return [str(failure)]
            problems = check(scenario, stub, out, folder)
            problems += check_forbidden(doc, stub)
            if scenario["name"] == "steps" and (folder / "result.mp4").read_bytes() != READY:
                problems.append("скачанный файл отличается от ожидаемого")
            return problems
    finally:
        stub.close()


def _peak(command: list[str], env: dict[str, str], spec: Path, folder: Path) -> tuple[dict[str, Any], int]:
    done = subprocess.run(
        [*command, str(spec)], cwd=folder, env=env, capture_output=True, text=True, timeout=900, check=False
    )
    if done.returncode != 0:
        raise RuntimeError(done.stdout + done.stderr)
    out: dict[str, Any] = json.loads(done.stdout.strip().splitlines()[-1])
    return out, int(out["peak_kib"])


def extended_stream(doc: dict[str, Any], command: list[str], env: dict[str, str]) -> list[str]:
    """Файл 256 МиБ идёт потоком: пик памяти процесса меньше предела, сервер получил файл целиком."""
    with tempfile.TemporaryDirectory(prefix="vub-big-") as tmp:
        folder = Path(tmp)
        big = folder / "big.mp4"
        with big.open("wb") as handle:
            handle.write(b"HEAD" * 1024)
            handle.truncate(BIG - 4096)
            handle.seek(BIG - 4096)
            handle.write(b"TAIL" * 1024)
        digest = hashlib.sha256()
        with big.open("rb") as handle:
            for chunk in iter(lambda: handle.read(MIB), b""):
                digest.update(chunk)
        server = {"uploads": [{"status": 201, "body": {"@": "upload"}}], "put": [{"status": 200}]}
        stub = Stub(server, doc["fixtures"])
        try:
            spec = {"base_url": stub.base, "workdir": str(folder), "clients": DEFAULT_CLIENT, "options": {},
                    "ops": [{"op": "upload", "file": "big.mp4"}]}  # fmt: skip
            path = folder / "scenario.json"
            path.write_text(json.dumps(spec), encoding="utf-8")
            out, peak_kib = _peak(command, env, path, folder)
            put = next(r for r in stub.requests if r.method == "PUT")
        finally:
            stub.close()
        problems: list[str] = []
        if not out["results"][0]["ok"]:
            problems.append(f"передача не удалась: {out}")
        if put.length != BIG or put.sha256 != digest.hexdigest():
            problems.append(f"сервер получил {put.length} из {BIG} байт или другой файл")
        if peak_kib / 1024 >= PEAK_LIMIT_MIB:
            problems.append(f"пик памяти {peak_kib / 1024:.0f} МиБ, предел {PEAK_LIMIT_MIB}")
        return problems


def extended_long_run(doc: dict[str, Any], command: list[str], env: dict[str, str]) -> list[str]:
    """Длинная череда файлов не копит память: рост кучи между четвертью и концом меньше 3 МиБ."""
    with tempfile.TemporaryDirectory(prefix="vub-many-") as tmp:
        folder = Path(tmp)
        make_files(folder, {"clip.mp4": 64})
        stub = Stub({"auto": {"pool": 100}}, doc["fixtures"], record=False)
        try:
            op = {"op": "create_many", "file": "clip.mp4", "count": MANY, "concurrency": 100, "memory_probe": True}
            spec = {"base_url": stub.base, "workdir": str(folder), "clients": DEFAULT_CLIENT,
                    "options": {"poll_interval": 0.0}, "ops": [op]}  # fmt: skip
            path = folder / "scenario.json"
            path.write_text(json.dumps(spec), encoding="utf-8")
            started = time.monotonic()
            out, _ = _peak(command, env, path, folder)
            elapsed = time.monotonic() - started
        finally:
            stub.close()
        value = out["results"][0]["value"]
        growth = value["heap_end"] - value["heap_quarter"]
        sys.stdout.write(f"MEMORY files={MANY} growth={growth} elapsed={elapsed:.1f}s\n")
        problems: list[str] = []
        if value["done"] != MANY or value["errors"] != 0:
            problems.append(f"готово {value['done']} из {MANY}, ошибок {value['errors']}")
        if growth >= 3 * MIB:
            problems.append(f"куча выросла на {growth / MIB:.1f} МиБ")
        if stub.max_open > 100:
            problems.append(f"одновременно {stub.max_open} заданий")
        return problems


def report(lang: str, name: str, problems: list[str]) -> int:
    sys.stdout.write(f"{'FAIL' if problems else 'ok  '} {lang} {name}\n")
    for problem in problems:
        sys.stdout.write(f"     {problem}\n")
    return int(bool(problems))


def run_scenarios(
    doc: dict[str, Any], lang: str, wanted: set[str], command: list[str], env: dict[str, str]
) -> int:
    """Число сценариев с расхождением."""
    return sum(
        report(lang, scenario["name"], run_scenario(doc, scenario, command, env))
        for scenario in sorted(doc["scenarios"], key=lambda item: item["name"])
        if not wanted or scenario["name"] in wanted
    )


def run_extended(doc: dict[str, Any], lang: str, command: list[str], env: dict[str, str]) -> int:
    """Число расширенных проверок с расхождением."""
    checks = [("stream_256_mib", extended_stream)]
    if lang in {"python", "javascript"}:
        checks.append(("long_run_memory_flat", extended_long_run))
    return sum(report(lang, name, function(doc, command, env)) for name, function in checks)


def main(argv: list[str]) -> int:
    args = [a for a in argv if not a.startswith("--")]
    extended = "--extended" in argv
    if not args or args[0] not in LANGS:
        sys.stderr.write(__doc__ or "")
        return 2
    lang, wanted = args[0], set(args[1:])
    doc = load()
    failed = 0
    with tempfile.TemporaryDirectory(prefix="vub-build-") as tmp:
        home = Path(tmp)
        env = clean_env(home)
        try:
            command = build(lang, home, env)
        except NoToolchainError:
            hint = _ENV_NAMES.get(lang, "")
            sys.stderr.write(f"не запущено: нет среды {lang}; задайте {hint} или добавьте её в PATH\n")
            return 2
        except RuntimeError as failure:
            sys.stderr.write(f"сборка ведущей программы не удалась:\n{failure}\n")
            return 1
        failed += run_scenarios(doc, lang, wanted, command, env)
        if extended:
            failed += run_extended(doc, lang, command, env)
    sys.stdout.write(f"{'ПРОВАЛ' if failed else 'ПРОШЛО'}: расхождений {failed}\n")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
