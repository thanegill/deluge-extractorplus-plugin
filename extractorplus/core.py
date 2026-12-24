# -*- coding: utf-8 -*-
# Copyright (C) 2019-2022 Digitalhigh <donate.to.digitalhigh@gmail.com>
#
# Based on Simple Extractor and Extractor Plugins:
# Copyright (C) 2015 Chris Yereaztian <chris.yereaztian@gmail.com>
# Copyright (C) 2009 Andrew Resch <andrewresch@gmail.com>
# Copyright (C) 2008 Martijn Voncken <mvoncken@gmail.com>
#
# This file is part of the Extractor Plus plugin and is licensed under GNU General Public License 3.0, or later, with
# the additional special exception to link portions of this program with the OpenSSL library.
# See LICENSE for more details.
#

from __future__ import unicode_literals

import datetime
import logging
import ntpath
import os
import shutil
import subprocess
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from shutil import which
from threading import Thread, Lock

import deluge.component as component
import deluge.configmanager
import pkg_resources
from deluge.common import windows_check
from deluge.configmanager import ConfigManager
from deluge.core.rpcserver import export
from deluge.plugins.pluginbase import CorePluginBase

from extractorplus.RepeatedTimer import RepeatedTimer

log = logging.getLogger(__name__)

DEFAULT_PREFS = {'extract_path': '',
                 'extract_in_place': False,
                 'extract_selected_folder': False,
                 'extract_torrent_root': True,
                 'append_matched_label': False,
                 'append_archive_name': False,
                 'label_filter': '',
                 'auto_cleanup': False,
                 'cleanup_time': 2,
                 'max_extract_threads': 2,
                 'extracted': [],
                 'work_dirs': []
                 }

# Each archive is unpacked in a directory of its own, named
# .extractorplus-<torrent id>-<random>, inside its destination. The config's
# work_dirs lists the ones on disk, so a restart can delete what a killed daemon
# left behind; ACTIVE_WORK_DIRS holds the ones in use by this process.
WORK_DIR_PREFIX = '.extractorplus-'
ACTIVE_WORK_DIRS = set()

# These report warnings, with everything unpacked, as exit code 1.
WARNING_EXIT_COMMANDS = ('unzip', '7zr')

EXTRACTED_FILES = {}
EXTRACT_COMMANDS = {}
EXTRA_COMMANDS = {}

if windows_check():
    egg_path = pkg_resources.resource_filename(__name__, "7z.exe")
    log.debug("Local path %s" % egg_path)
    win_7z_exes = [
        egg_path,
        '7z.exe',
        'C:\\Program Files\\7-Zip\\7z.exe',
        'C:\\Program Files (x86)\\7-Zip\\7z.exe'
    ]

    ext_7z = ['.r00', '.rar', '.zip', '.tar', '.7z', '.xz', '.lzma']
    # 7-zip on windows cannot extract tar.* with single command, so we do some pipe magic to one-shot it
    ext_tar = ['.tar.bz2', '.tbz', '.tar.xz', '.txz', '.tar.gz', '.tgz', '.tar.lzma', '.tlz']
    for win_7z_exe in win_7z_exes:
        if which(win_7z_exe):
            l1_cmds = [win_7z_exe, 'x', '-y', '-aoa']
            l1t_cmds = [win_7z_exe, 'x', '-y', '-so', '-aoa']
            l2_cmds = [win_7z_exe, 'x', '-y', '-ttar', '-si', '-aoa']
            log.debug("Found 7z: %s" % win_7z_exe)
            cmds = dict.fromkeys(ext_7z, l1_cmds)
            EXTRACT_COMMANDS = {**cmds, **dict.fromkeys(ext_tar, l1t_cmds)}
            EXTRA_COMMANDS = dict.fromkeys(ext_tar, l2_cmds)
            break

else:
    required_cmds = ['unrar', 'unzip', 'tar', '7zr']

    EXTRACT_COMMANDS = {
        '.rar': ['unrar', 'x', '-o+', '-y'],
        '.r00': ['unrar', 'x', '-o+', '-y'],
        '.tar': ['tar', '-xf'],
        '.zip': ['unzip'],
        '.tar.gz': ['tar', '-xzf'],
        '.tgz': ['tar', '-xzf'],
        '.tar.bz2': ['tar', '-xjf'],
        '.tbz': ['tar', '-xjf'],
        '.tar.lzma': ['tar', '--lzma', '-xf'],
        '.tlz': ['tar', '--lzma', '-xf'],
        '.tar.xz': ['tar', '-xJf'],
        '.txz': ['tar', '-xJf'],
        '.7z': ['7zr', 'x']
    }
    # Test command exists and if not, remove.
    for command in required_cmds:
        if not which(command):
            for k, v in list(EXTRACT_COMMANDS.items()):
                if command in v[0]:
                    log.warning('%s not found, disabling support for %s' % (command, k))
                    del EXTRACT_COMMANDS[k]

if len(EXTRACT_COMMANDS) == 0:
    raise Exception('No archive extracting programs found, plugin will be disabled.')


class Core(CorePluginBase):
    def __init__(self, plugin_name):
        super().__init__(plugin_name)
        self.EXTRACT_COUNT = 0
        self.EXTRACT_TOTAL = 0
        self.check_thread = None
        self.config = deluge.configmanager.ConfigManager(
            'extractorplus.conf', DEFAULT_PREFS
        )
        self.extract_lock = Lock()
        self.extract_pool = None

    def enable(self):
        log.info("ExtractorPlus enabled.")
        self.config = deluge.configmanager.ConfigManager(
            'extractorplus.conf', DEFAULT_PREFS
        )
        if "append_archive_name" not in self.config:
            self.config["append_archive_name"] = False
            self.config.save()
        if "auto_cleanup" not in self.config:
            self.config["auto_cleanup"] = False
            self.config.save()
        if "cleanup_time" not in self.config:
            self.config["cleanup_time"] = 2
            self.config.save()
        if self.config["cleanup_time"] < 1:
            self.config["cleanup_time"] = 1
            self.config.save()
        if not self.config['extract_path']:
            self.config['extract_path'] = deluge.configmanager.ConfigManager(
                'core.conf'
            )['download_location']
        self.remove_stale_work_dirs()
        self.check_thread = RepeatedTimer(30, self.check_cleanup)
        if self.config['auto_cleanup']:
            log.info("Starting check thread...")
            self.check_thread.start()
        else:
            try:
                self.check_thread.stop()
            except Exception as q:
                log.info("Exception stopping check thread: %s" % q)
        
        # Initialize thread pool for extraction
        max_threads = self.config['max_extract_threads']
        self.extract_pool = ThreadPoolExecutor(max_workers=max_threads)
        
        component.get('EventManager').register_event_handler(
            'TorrentFinishedEvent', self._on_torrent_finished
        )

    def disable(self):
        component.get('EventManager').deregister_event_handler(
            'TorrentFinishedEvent', self._on_torrent_finished
        )
        if self.check_thread:
            try:
                self.check_thread.stop()
            except Exception as q:
                log.info("Exception stopping check thread: %s" % q)
                
        # Shutdown the thread pool
        if self.extract_pool:
            try:
                self.extract_pool.shutdown(wait=True)
            except Exception as e:
                log.error(f"Error shutting down thread pool: {e}")

    def update(self):
        pass

    def check_cleanup(self):
        if not self.config['auto_cleanup']:
            return
        now = time.time()
        cleanup_time = self.config['cleanup_time']
        new_extracted = []
        extracted = self.config['extracted']
        save = False
        for f in extracted:
            if os.path.exists(f):
                file_time = os.path.getmtime(f)
                file_age = now - file_time
                if file_age / 3600 >= cleanup_time:
                    log.info("Auto-deleting %s after %s hour(s)." % (f, cleanup_time))
                    os.remove(f)
                    save = True
                else:
                    new_extracted.append(f)
            else:
                log.info("File %s no longer exists, removing from tracking." % f)
                save = True
        if save:
            self.config['extracted'] = new_extracted
            self.config.save()

    def _on_torrent_finished(self, torrent_id):
        """
        This is called when a torrent finishes and checks if any files to extract.
        """
        tid = component.get('TorrentManager').torrents[torrent_id]
        self.EXTRACT_TOTAL = 0
        t_status = tid.get_status([], False, False, True)
        do_extract = False
        tid.is_finished = False
        tid.update_state()
        torrent_name = t_status['name']
        log.info("Processing completed torrent: %s" % torrent_name)
        # Fetch our torrent's label
        labels = self.get_labels(torrent_id)
        log.debug("Labels collected for %s: %s" % (torrent_name, labels))
        # If we've set a label filter, process it
        filters = self.config['label_filter'].replace(" ", "")
        matched_label = None
        to_extract = []
        if filters != "":
            if len(labels) > 0:
                # Make the label list once, save needless processing.
                if "," in self.config['label_filter']:
                    label_list = filters.split(",")
                else:
                    label_list = [filters]
                log.debug("Filters collected: %s" % label_list)

                # Make sure there's actually a label
                for label in labels:
                    if label in label_list:
                        log.info("Label match (%s), checking %s for archives." % (label, torrent_name))
                        matched_label = label
                        do_extract = True
                        break
                    # We don't need to keep checking labels if we've found a match
                    if do_extract:
                        break
        # Otherwise, we just extract everything
        else:
            log.info("No label filters, extracting: %s" % torrent_name)
            do_extract = True

        if do_extract:
            # Get all the configuration settings
            extract_in_place = self.config["extract_in_place"]
            extract_selected_folder = self.config["extract_selected_folder"]
            extract_torrent_root = self.config["extract_torrent_root"]
            append_label = self.config["append_matched_label"]
            append_archive = self.config["append_archive_name"]
            
            # Log current settings for debugging
            log.info(f"Current extraction settings: In-Place={extract_in_place}, Torrent Root={extract_torrent_root}, Selected Folder={extract_selected_folder}")
            
            # Ensure only one extraction mode is active - prioritize in-place, then torrent root, then selected folder
            if extract_in_place:
                extract_torrent_root = False
                extract_selected_folder = False
                log.info("Extraction mode: In-Place (prioritized)")
            elif extract_torrent_root:
                extract_selected_folder = False
                log.info("Extraction mode: Torrent Root")
            elif extract_selected_folder:
                log.info("Extraction mode: Selected Folder")
            else:
                # Default to Selected Folder if no option is explicitly set
                extract_selected_folder = True
                log.info("Extraction mode: Selected Folder (default)")
            
            # Define the base destination based on the extraction mode
            if extract_selected_folder:
                dest = Path(self.config["extract_path"])
                # Append matched label if configured
                if append_label and matched_label is not None:
                    dest = dest.joinpath(matched_label)
                    log.info(f"Appending label to destination: {dest}")
            elif extract_torrent_root:
                dest = Path(t_status['download_location']).joinpath(t_status['name'])
                log.info(f"Using torrent root as destination: {dest}")
            else:
                # For in-place extraction, we'll set a default dest but override per file
                # We actually don't need a default dest for in-place since each file sets its own
                # But setting it to the download location as a fallback
                dest = Path(t_status['download_location'])
                log.info(f"Using in-place extraction with base path: {dest}")
            
            files = tid.get_files()

            for f in files:
                file = f['path']
                file_dest = dest
                
                # Override destination to file path if in_place is set
                if extract_in_place:
                    # For in-place extraction, use the directory containing the archive
                    parent_dir = os.path.dirname(f['path'])
                    f_parent = Path(t_status['download_location']).joinpath(parent_dir)
                    
                    # Make sure the path exists
                    if not os.path.exists(f_parent):
                        try:
                            os.makedirs(f_parent)
                            log.info(f"Created parent directory for in-place extraction: {f_parent}")
                        except Exception as e:
                            log.error(f"Failed to create parent directory {f_parent}: {e}")
                    
                    log.info(f"In-place extraction for {file} to parent directory: {f_parent}")
                    file_dest = f_parent

                file_root, file_ext = os.path.splitext(f['path'])
                file_ext_sec = os.path.splitext(file_root)[1]
                if file_ext_sec == ".tar":
                    file_ext = file_ext_sec + file_ext
                    file_root = os.path.splitext(file_root)[0]
                
                # If it's not extractable, move on.
                if file_ext not in EXTRACT_COMMANDS:
                    continue

                if append_archive:
                    file_name = ntpath.basename(f['path'])
                    archive_name = os.path.splitext(file_name)[0]
                    file_dest = Path(file_dest).joinpath(archive_name)
                    log.info(f"Appending archive name: final destination is {file_dest}")

                # Check to prevent double extraction with rar/r00 files
                if file_ext == '.r00' and any(x['path'] == file_root + '.rar' for x in files):
                    log.debug('Skipping file with .r00 extension because a matching .rar file exists: %s' % file)
                    continue

                # Check for RAR archives with PART in the name
                if file_ext == '.rar' and 'part' in file_root:
                    part_num = file_root.split('part')[1]
                    if part_num.isdigit() and int(part_num) != 1:
                        log.debug('Skipping remaining multi-part rar files: %s' % file)
                        continue
                
                # Make sure the path is properly quoted for logging
                log.info(f"Creating ExtractObject for {f['path']} with destination: {file_dest}")
                eo = ExtractObject(f['path'], file_dest)
                to_extract.append(eo)

        if len(to_extract) > 0:
            thread = Thread(target=self.process_files, args=(to_extract, t_status, torrent_id, torrent_name))
            thread.start()
        else:
            tid.is_finished = True
            tid.update_state()
            log.info("Processing complete for torrent: %s" % torrent_name)

    """
    """

    def process_files(self, files: list, t_status: object, torrent_id: str, torrent_name: str) -> object:
        torrent = component.get('TorrentManager').torrents[torrent_id]
        try:
            self.extract_files(files, t_status, torrent_id)
        except Exception as e:
            log.error(f"Extract Exception: {e}")
        finally:
            torrent.is_finished = True
            torrent.update_state()
        log.info("Processing complete for torrent: %s" % torrent_name)

    def extract_files(self, files: list, t_status: object, torrent_id: str):
        extract_objects = []
        file: ExtractObject
        for file in files:
            full_command = None
            file_root, file_ext = os.path.splitext(file.path)
            file_ext_sec = os.path.splitext(file_root)[1]
            if file_ext_sec == ".tar":
                file_ext = file_ext_sec + file_ext
            log.info("Extracting %s" % file.path)
            fpath = os.path.normpath(os.path.join(t_status['download_location'], file.path))
            file.path = fpath
            # Get base commands
            full_command = EXTRACT_COMMANDS[file_ext].copy()
            # Append file path
            file.command1 = full_command
            # Check to see if we need two steps for windows/7z
            if file_ext in EXTRA_COMMANDS:
                file.command2 = EXTRA_COMMANDS[file_ext].copy()
            extract_objects.append(file)

        if len(extract_objects) > 0:
            futures = []
            
            # Submit extraction tasks to the thread pool
            for ex_obj in extract_objects:
                futures.append(self.extract_pool.submit(self.do_extract, ex_obj, torrent_id))
            
            # Wait for all extractions to complete
            for future in futures:
                error = future.exception()  # This will block until the extraction is complete
                if error is not None:
                    log.error(f"Extract Exception: {error}")

    def do_extract(self, to_extract, torrent_id):
        """
        Unpack one archive in a work directory, then move the result into its destination.

        :param torrent_id:
        :type to_extract: ExtractObject
        """
        destination = str(to_extract.destination)
        work_dir = None
        try:
            os.makedirs(destination, exist_ok=True)
            work_dir = self.create_work_dir(destination, torrent_id)
            if self.run_extract_commands(to_extract, work_dir):
                self.make_directories_writable(work_dir)
                with self.extract_lock:
                    moved = self.move_contents(work_dir, destination, self.torrent_inodes(torrent_id))
                    now = datetime.datetime.now().timestamp()
                    for path in moved:
                        # Not every platform can set a symlink's own times.
                        os.utime(path, (now, now), follow_symlinks=os.utime not in os.supports_follow_symlinks)
                    self.config['extracted'] = self.config['extracted'] + [p for p in moved if self.is_encodable(p)]
                    self.config.save()
                if any(names for _, _, names in os.walk(work_dir)):
                    log.warning(f"Extracted {to_extract.path} to {destination} only in part")
                else:
                    log.info(f"Extracted {to_extract.path} to {destination}")
        except Exception as e:
            log.error(f"Extract Exception: {e}")
        finally:
            if work_dir is not None:
                self.remove_work_dir(work_dir)

    @staticmethod
    def run_extract_commands(to_extract, work_dir):
        """Run the archive's extract commands in work_dir and return whether they succeeded."""
        command = to_extract.command1 + [to_extract.path]
        log.info(f"Extracting with command: {command} in {work_dir}")
        # A pipe nobody reads blocks the command once it is full.
        stdout = subprocess.DEVNULL if to_extract.command2 is None else subprocess.PIPE
        ps = subprocess.Popen(command, cwd=work_dir, stdout=stdout)
        if to_extract.command2 is not None:
            subprocess.check_output(to_extract.command2, cwd=work_dir, stdin=ps.stdout)
        ps.wait()
        if ps.returncode == 1 and command[0] in WARNING_EXIT_COMMANDS:
            log.warning(f"{command[0]} reported warnings for {to_extract.path}")
            return True
        if ps.returncode != 0:
            log.error(f"Extract failed for {to_extract.path} with code {ps.returncode}")
        return ps.returncode == 0

    @staticmethod
    def torrent_inodes(torrent_id):
        """Identify the torrent's own files on disk, or return None if it was removed."""
        torrent = component.get('TorrentManager').torrents.get(torrent_id)
        if torrent is None:
            return None
        location = torrent.get_status(['download_location'])['download_location']
        inodes = set()
        for file in torrent.get_files():
            try:
                info = os.stat(os.path.join(location, file['path']))
            except OSError:
                continue
            inodes.add((info.st_dev, info.st_ino))
        return inodes

    def move_contents(self, source, destination, torrent_inodes):
        """
        Rename everything in source into destination, merging into directories that exist there.

        A file of the torrent itself is never replaced, and if the torrent was
        removed, nothing is. What cannot be moved stays in source. Returns the
        paths that are new in destination.
        """
        moved = []
        for name in os.listdir(source):
            src = os.path.join(source, name)
            dest = os.path.join(destination, name)
            exists = os.path.lexists(dest)
            if self.is_real_dir(src) and self.is_real_dir(dest):
                moved += self.move_contents(src, dest, torrent_inodes)
                continue
            try:
                if exists:
                    info = os.lstat(dest)
                    if torrent_inodes is None or (info.st_dev, info.st_ino) in torrent_inodes:
                        log.warning(f"Not replacing {dest}: it may belong to the torrent")
                        continue
                os.replace(src, dest)
            except OSError as e:
                log.error(f"Failed to move {src} to {dest}: {e}")
                continue
            if not exists:
                moved.append(dest)
        return moved

    @staticmethod
    def is_real_dir(path):
        return os.path.isdir(path) and not os.path.islink(path)

    @staticmethod
    def is_encodable(path):
        """Whether the config can store path: one that is not valid UTF-8 makes every later save fail."""
        try:
            path.encode('utf8')
        except UnicodeEncodeError:
            return False
        return True

    def make_directories_writable(self, work_dir):
        """Let the owner rename and delete everything in work_dir, whatever modes the archive set."""
        if not self.is_real_dir(work_dir):
            return
        self.add_owner_access(work_dir)
        for root, names, _ in os.walk(work_dir):
            for name in names:
                path = os.path.join(root, name)
                if not os.path.islink(path):
                    self.add_owner_access(path)

    @staticmethod
    def add_owner_access(directory):
        mode = os.stat(directory).st_mode
        if mode & 0o700 != 0o700:
            # Only the permission bits: systemd's RestrictSUIDSGID refuses setgid.
            os.chmod(directory, (mode & 0o777) | 0o700)

    def create_work_dir(self, destination, torrent_id):
        with self.extract_lock:
            work_dir = tempfile.mkdtemp(prefix=f"{WORK_DIR_PREFIX}{torrent_id}-", dir=destination)
            ACTIVE_WORK_DIRS.add(work_dir)
            if self.is_encodable(work_dir):
                self.config['work_dirs'] = self.config['work_dirs'] + [work_dir]
                self.config.save()
        return work_dir

    def remove_work_dir(self, work_dir):
        with self.extract_lock:
            try:
                self.make_directories_writable(work_dir)
            except OSError as e:
                log.warning(f"Failed to make {work_dir} writable: {e}")
            shutil.rmtree(work_dir, ignore_errors=True)
            ACTIVE_WORK_DIRS.discard(work_dir)
            # One that could not be deleted stays listed for the next start.
            if not os.path.lexists(work_dir):
                self.config['work_dirs'] = [d for d in self.config['work_dirs'] if d != work_dir]
                self.config.save()

    def remove_stale_work_dirs(self):
        """Delete the work directories that an earlier, killed daemon left behind."""
        for work_dir in list(self.config['work_dirs']):
            if work_dir in ACTIVE_WORK_DIRS or not os.path.basename(work_dir).startswith(WORK_DIR_PREFIX):
                continue
            log.info(f"Deleting {work_dir}, left by an interrupted extraction")
            self.remove_work_dir(work_dir)

    @staticmethod
    def get_labels(torrent_id):
        """
         Asking the system about the labels isn't very cool, so try this instead
        """
        labels = []
        label_config = ConfigManager('label.conf', defaults=False)
        if 'torrent_labels' in label_config:
            log.debug("We have a Label config.")
            if torrent_id in label_config['torrent_labels']:
                labels.append(label_config['torrent_labels'][torrent_id])

        label_plus_config = ConfigManager('labelplus.conf', defaults=False)
        if 'mappings' in label_plus_config:
            log.debug("We have a label plus config.")
            if torrent_id in label_plus_config['mappings']:
                mapping = label_plus_config['mappings'][torrent_id]
                labels.append(label_plus_config['labels'][mapping]['name'])

        return labels

    @export
    def set_config(self, config):
        """Sets the config dictionary."""
        auto_clean = self.config['auto_cleanup']
        max_threads = self.config['max_extract_threads']
        
        for key in config:
            self.config[key] = config[key]
            
        if auto_clean != self.config['auto_cleanup']:
            auto_clean = self.config['auto_cleanup']
            if auto_clean:
                self.check_thread.start()
            else:
                self.check_thread.stop()
                
        # Update thread pool if max_threads changed
        if max_threads != self.config['max_extract_threads']:
            # Shutdown existing pool and create a new one with updated thread count
            if self.extract_pool:
                self.extract_pool.shutdown(wait=False)
            self.extract_pool = ThreadPoolExecutor(max_workers=self.config['max_extract_threads'])
            
        self.config.save()

    @export
    def get_config(self):
        """Returns the config dictionary."""
        return self.config.config

    @export
    def force_extract(self, torrent_id):
        """
        Manually starts the extraction process for a torrent regardless of its state.
        """
        log.info("Force extraction requested for torrent ID: %s", torrent_id)
        
        # Get the torrent manager
        torrent_manager = component.get('TorrentManager')
        
        # Check if the torrent exists
        if torrent_id not in torrent_manager.torrents:
            log.error("Torrent ID %s not found.", torrent_id)
            return False
            
        torrent = torrent_manager.torrents[torrent_id]
        
        # Check if the torrent is completed by checking its progress
        try:
            t_status = torrent.get_status(['progress', 'name'])
            log.info("Checking if torrent '%s' is complete (progress: %.2f%%)", 
                    t_status['name'], t_status['progress'])
            
            if t_status['progress'] < 100:
                log.warning("Torrent %s is not completed yet (%.2f%%), skipping force extraction", 
                           t_status['name'], t_status['progress'])
                return False
        except Exception as e:
            log.error("Error checking torrent completion status: %s", str(e))
            return False
        
        # Log the extraction configuration
        log.info("Using extraction settings: In-Place=%s, Torrent Root=%s, Selected Folder=%s",
                self.config["extract_in_place"],
                self.config["extract_torrent_root"],
                self.config["extract_selected_folder"])
        
        # Get full torrent status and manually trigger the extraction process
        log.info("Starting extraction for torrent: %s", t_status['name'])
        try:
            self._on_torrent_finished(torrent_id)
            log.info("Extraction process started successfully for %s", t_status['name'])
            return True
        except Exception as e:
            log.error("Error during force extraction: %s", str(e))
            return False


class ExtractObject:
    def __init__(self, path, destination):
        self.path = path
        self.destination = destination
        self.command1 = None
        self.command2 = None
