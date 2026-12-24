import io
import logging
import multiprocessing
import os
import tarfile
import threading
import time
import types
from concurrent.futures import ThreadPoolExecutor

import deluge.component
import deluge.configmanager
import pytest

from extractorplus.core import WORK_DIR_PREFIX, Core, ExtractObject

TORRENT_ID = "a" * 40


class Torrent:
    """The parts of deluge's Torrent the plugin uses, for a torrent in location."""

    def __init__(self, location):
        self.location = location
        self.files = []
        self.is_finished = False
        self.state_updates = 0

    def get_status(self, keys):
        return {"download_location": str(self.location)}

    def get_files(self):
        return [{"path": path} for path in self.files]

    def update_state(self):
        self.state_updates += 1


@pytest.fixture
def torrents(destination):
    return {TORRENT_ID: Torrent(destination)}


@pytest.fixture
def make_core(monkeypatch, tmp_path, torrents):
    config_dir = tmp_path / "config"
    config_dir.mkdir()
    deluge.configmanager.set_config_dir(str(config_dir))
    components = {
        "RPCServer": types.SimpleNamespace(
            register_object=lambda *args: None,
            deregister_object=lambda *args: None,
        ),
        "TorrentManager": types.SimpleNamespace(torrents=torrents),
    }
    monkeypatch.setattr(deluge.component, "get", components.__getitem__)
    monkeypatch.setattr(deluge.component._ComponentRegistry, "components", {})
    return lambda: Core("ExtractorPlus")


@pytest.fixture
def destination(tmp_path):
    return tmp_path / "destination"


def extract(core, destination, script):
    """Run a shell script in place of an archive tool."""
    archive = ExtractObject("archive", destination)
    archive.command1 = ["sh", "-c", script]
    core.do_extract(archive, TORRENT_ID)


def contents(directory):
    return {
        str(path.relative_to(directory)): path.read_text()
        for path in directory.rglob("*")
        if path.is_file()
    }


def work_dirs(directory):
    return [name for name in os.listdir(directory) if name.startswith(WORK_DIR_PREFIX)]


def test_archives_extracted_at_once_do_not_move_each_others_files(
    make_core, tmp_path, destination
):
    core = make_core()
    started, finish = tmp_path / "started", tmp_path / "finish"
    os.mkfifo(started)
    os.mkfifo(finish)
    slow = threading.Thread(
        target=extract,
        args=(
            core,
            destination,
            f"printf half > slow; echo > {started}; read _ < {finish}; printf done > slow",
        ),
        daemon=True,
    )
    slow.start()
    started.read_text()

    extract(core, tmp_path / "other", "printf done > fast")
    assert contents(tmp_path / "other") == {"fast": "done"}
    assert not (destination / "slow").exists()

    finish.write_text("\n")
    slow.join(30)
    assert contents(destination) == {"slow": "done"}


def test_failed_extraction_leaves_nothing_for_the_next_one(make_core, destination):
    core = make_core()
    extract(core, destination, "printf half > bad; exit 3")
    assert os.listdir(destination) == []

    extract(core, destination, "printf done > good")
    assert contents(destination) == {"good": "done"}
    assert core.config["work_dirs"] == []


def test_existing_directory_is_merged_into(make_core, destination):
    core = make_core()
    (destination / "Subs").mkdir(parents=True)
    (destination / "Subs" / "old.srt").write_text("old")

    extract(core, destination, "mkdir Subs; printf new > Subs/new.srt")
    assert contents(destination) == {"Subs/old.srt": "old", "Subs/new.srt": "new"}
    assert core.config["extracted"] == [str(destination / "Subs" / "new.srt")]


def test_directory_never_replaces_a_symlink(make_core, tmp_path, destination):
    core = make_core()
    outside = tmp_path / "outside"
    outside.mkdir()
    destination.mkdir()
    (destination / "Subs").symlink_to(outside)

    extract(core, destination, "mkdir Subs; printf new > Subs/new.srt")
    assert (destination / "Subs").is_symlink()
    assert os.listdir(outside) == []


def test_killed_extraction_is_cleaned_up_at_the_next_start(make_core, destination):
    def daemon():
        extract(make_core(), destination, "printf half > film; kill -9 $PPID")

    process = multiprocessing.get_context("fork").Process(target=daemon)
    process.start()
    process.join(30)
    assert process.exitcode == -9
    assert not (destination / "film").exists()
    (leftover,) = work_dirs(destination)
    assert contents(destination / leftover) == {"film": "half"}

    (destination / "kept").write_text("kept")
    core = make_core()
    core.remove_stale_work_dirs()
    assert os.listdir(destination) == ["kept"]
    assert core.config["work_dirs"] == []


def test_cleanup_skips_a_work_dir_in_use(make_core, tmp_path, destination):
    core = make_core()
    started, finish = tmp_path / "started", tmp_path / "finish"
    os.mkfifo(started)
    os.mkfifo(finish)
    extraction = threading.Thread(
        target=extract,
        args=(
            core,
            destination,
            f"printf done > film; echo > {started}; read _ < {finish}",
        ),
        daemon=True,
    )
    extraction.start()
    started.read_text()

    core.remove_stale_work_dirs()
    assert len(work_dirs(destination)) == 1

    finish.write_text("\n")
    extraction.join(30)
    assert contents(destination) == {"film": "done"}


def test_cleanup_keeps_a_directory_without_the_prefix(make_core, destination):
    core = make_core()
    (destination / "film").mkdir(parents=True)
    core.config["work_dirs"] = [str(destination / "film")]
    core.remove_stale_work_dirs()
    assert (destination / "film").is_dir()


def test_cleanup_never_follows_a_symlink(make_core, tmp_path, destination):
    core = make_core()
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "film").write_text("kept")
    outside.chmod(0o555)
    destination.mkdir()
    link = destination / f"{WORK_DIR_PREFIX}{TORRENT_ID}-x"
    link.symlink_to(outside)
    core.config["work_dirs"] = [str(link)]
    core.remove_stale_work_dirs()
    assert contents(outside) == {"film": "kept"}
    assert outside.stat().st_mode & 0o777 == 0o555


def test_cleanup_runs_when_the_plugin_is_enabled(make_core, monkeypatch, destination):
    core = make_core()
    events = types.SimpleNamespace(
        register_event_handler=lambda *args: None,
        deregister_event_handler=lambda *args: None,
    )
    get = deluge.component.get
    monkeypatch.setattr(
        deluge.component, "get", lambda name: events if name == "EventManager" else get(name)
    )
    leftover = destination / f"{WORK_DIR_PREFIX}{TORRENT_ID}-x"
    leftover.mkdir(parents=True)
    core.config["work_dirs"] = [str(leftover)]
    core.config["extract_path"] = "/nonexistent"
    core.enable()
    core.disable()
    assert not leftover.exists()


@pytest.mark.parametrize("command, extracted", [("unzip", True), ("unrar", False)])
def test_exit_code_1_is_a_warning_only_for_unzip_and_7zr(
    make_core, monkeypatch, tmp_path, destination, command, extracted
):
    tool = tmp_path / command
    tool.write_text("#!/bin/sh\nprintf done > film\nexit 1\n")
    tool.chmod(0o755)
    monkeypatch.setenv("PATH", str(tmp_path), prepend=os.pathsep)
    archive = ExtractObject("archive", destination)
    archive.command1 = [command]
    make_core().do_extract(archive, TORRENT_ID)
    assert (destination / "film").exists() == extracted


def test_torrents_own_files_are_never_replaced(make_core, torrents, destination, caplog):
    caplog.set_level(logging.INFO)
    core = make_core()
    (destination / "Sample").mkdir(parents=True)
    torrents[TORRENT_ID].files = ["release.nfo", "Sample/film"]
    for path in torrents[TORRENT_ID].files + ["earlier"]:
        (destination / path).write_text("seeded")

    extract(
        core,
        destination,
        "mkdir Sample; for f in release.nfo Sample/film earlier film; do printf new > $f; done",
    )
    assert contents(destination) == {
        "release.nfo": "seeded",
        "Sample/film": "seeded",
        "earlier": "new",
        "film": "new",
    }
    assert core.config["extracted"] == [str(destination / "film")]
    assert f"Extracted archive to {destination}" not in caplog.messages


def test_nothing_is_replaced_for_a_removed_torrent(make_core, torrents, destination):
    core = make_core()
    destination.mkdir()
    (destination / "release.nfo").write_text("old")
    torrents.clear()

    extract(core, destination, "printf new > release.nfo; printf new > film")
    assert contents(destination) == {"release.nfo": "old", "film": "new"}


def test_a_failed_move_does_not_stop_the_others(make_core, destination, caplog):
    caplog.set_level(logging.INFO)
    core = make_core()
    for name in ("a", "c"):
        (destination / name).mkdir(parents=True)

    extract(core, destination, "for f in a b c d; do printf new > $f; done")
    assert contents(destination) == {"b": "new", "d": "new"}
    assert sorted(core.config["extracted"]) == [str(destination / "b"), str(destination / "d")]
    assert f"Extracted archive to {destination}" not in caplog.messages
    assert work_dirs(destination) == []


@pytest.mark.parametrize("exit_code", [0, 1])
def test_read_only_directories_are_moved_or_deleted(make_core, destination, exit_code):
    core = make_core()
    extract(
        core,
        destination,
        "mkdir -p top/sub; printf new > top/sub/film; chmod 555 top/sub top .;"
        f" exit {exit_code}",
    )
    assert work_dirs(destination) == []
    assert contents(destination) == ({} if exit_code else {"top/sub/film": "new"})


def test_symlink_target_keeps_its_timestamp(make_core, tmp_path, destination):
    core = make_core()
    outside = tmp_path / "outside"
    outside.write_text("kept")
    os.utime(outside, (1, 1))
    extract(core, destination, f"ln -s {outside} link; ln -s /nonexistent dangling")
    assert outside.stat().st_mtime == 1
    assert sorted(core.config["extracted"]) == [
        str(destination / "dangling"),
        str(destination / "link"),
    ]


def tar(path, name, mode="w"):
    with tarfile.open(path, mode) as archive:
        member = tarfile.TarInfo(name)
        member.size = 3
        archive.addfile(member, io.BytesIO(b"new"))


def process(core, torrent, *archives):
    core.extract_pool = ThreadPoolExecutor(2)
    core.process_files(
        [ExtractObject(name, torrent.location) for name in archives],
        {"download_location": str(torrent.location)},
        TORRENT_ID,
        "torrent",
    )
    assert torrent.is_finished
    assert torrent.state_updates == 1


def test_name_that_is_not_utf8_does_not_break_the_config(make_core, torrents, destination):
    core = make_core()
    destination.mkdir()
    name = os.fsdecode(b"caf\xe9.srt")
    try:
        (destination / name).touch()
    except OSError:
        pytest.skip("this filesystem only stores UTF-8 names")
    (destination / name).unlink()
    tar(destination / "a.tar", name)
    tar(destination / "b.tar", "film")

    process(core, torrents[TORRENT_ID], "a.tar", "b.tar")
    assert (destination / name).read_text() == "new"
    assert (destination / "film").read_text() == "new"
    assert core.config["extracted"] == [str(destination / "film")]
    assert core.config.save()


def test_torrent_is_finished_after_a_failed_archive(make_core, torrents, destination):
    core = make_core()
    destination.mkdir()
    (destination / "bad.tar").write_text("not a tar")
    process(core, torrents[TORRENT_ID], "bad.tar")


@pytest.mark.parametrize("method", ["remove_work_dir", "extract_files"])
def test_torrent_is_finished_after_an_error(
    make_core, monkeypatch, torrents, destination, method
):
    def fail(*args):
        raise RuntimeError("test")

    core = make_core()
    destination.mkdir()
    tar(destination / "a.tar", "film")
    monkeypatch.setattr(core, method, fail)
    process(core, torrents[TORRENT_ID], "a.tar")


def test_torrent_is_finished_only_after_its_last_archive(
    make_core, monkeypatch, torrents, destination
):
    finished = []

    def do_extract(archive, torrent_id):
        if archive.path.endswith("broken.tar"):
            raise RuntimeError("test")
        time.sleep(0.5)
        finished.append(torrents[TORRENT_ID].is_finished)

    core = make_core()
    monkeypatch.setattr(core, "do_extract", do_extract)
    process(core, torrents[TORRENT_ID], "broken.tar", "slow.tar")
    assert finished == [False]


def test_a_command_that_prints_a_lot_does_not_hang(make_core, destination):
    extraction = threading.Thread(
        target=extract,
        args=(make_core(), destination, "head -c 1000000 /dev/zero; printf done > film"),
        daemon=True,
    )
    extraction.start()
    extraction.join(30)
    assert not extraction.is_alive()
    assert contents(destination) == {"film": "done"}


@pytest.mark.parametrize("archive", ["a.tar.xz", "a.txz"])
def test_xz_compressed_tar_is_extracted(make_core, torrents, destination, archive):
    destination.mkdir()
    tar(destination / archive, "film", "w:xz")
    process(make_core(), torrents[TORRENT_ID], archive)
    assert (destination / "film").read_text() == "new"
