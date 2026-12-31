#!/usr/bin/env python3
import atexit
import json
import io
import os
import shlex
import shutil
import socket
import ssl
import struct
import subprocess
import sys
import tempfile
import unittest
from concurrent.futures import wait
from contextlib import contextmanager
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest.mock import ANY, MagicMock, patch

# Keep tests away from a live installation on the same host.
TEST_ROOT = Path(tempfile.mkdtemp(prefix="x-tweet-bot-tests-"))
atexit.register(shutil.rmtree, TEST_ROOT, ignore_errors=True)
os.environ["STATE_DIR"] = str(TEST_ROOT / "state")

import bot
import video_downloader
import config_cli

config_cli.ENV_PATH = TEST_ROOT / "x-tweet-telegram-bot.env"
config_cli.STATE_PATH = bot.ACL_PATH
config_cli.COOKIE_PATH = bot.COOKIES_PATH
config_cli.COOKIE_ALERT_PATH = bot.COOKIE_ALERT_PATH
bot.CONTROL_PATH = config_cli.CONTROL_PATH = TEST_ROOT / "control.json"


def wait_for_inline_idle(service, timeout: float = 5) -> None:
    with service.inline_futures_lock:
        futures = set(service.inline_futures)
    if futures:
        wait(futures, timeout=timeout)


@contextmanager
def stalled_http_server(tls=False):
    stopped = bot.threading.Event()

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *_args):
            pass

        def handle(self):
            try:
                super().handle()
            except (ConnectionResetError, BrokenPipeError):
                pass  # The client deliberately aborts these test connections.

        def do_POST(self):
            stopped.wait(3)  # Leave the upload unread so the sender blocks.

        def do_GET(self):
            if self.path == "/step":
                stopped.wait(0.18)
            self.send_response(500 if self.path == "/error" else 200)
            if self.path in {"/ok", "/step"}:
                self.send_header("Content-Length", "2")
                self.end_headers()
                self.wfile.write(b"ok")
                return
            self.send_header("Content-Length", "1000")
            self.send_header("Connection", "close")
            self.end_headers()
            try:
                while not stopped.wait(0.03):
                    self.wfile.write(b"x")
                    self.wfile.flush()
            except OSError:
                pass

    with tempfile.TemporaryDirectory() as temporary:
        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        if tls:
            cert, key = Path(temporary) / "cert.pem", Path(temporary) / "key.pem"
            subprocess.run([shutil.which("openssl"), "req", "-x509", "-newkey", "rsa:2048",
                            "-nodes", "-days", "1", "-subj", "/CN=localhost",
                            "-addext", "subjectAltName=IP:127.0.0.1", "-keyout", str(key),
                            "-out", str(cert)], check=True, capture_output=True)
            context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            context.load_cert_chain(cert, key)
            server.socket = context.wrap_socket(server.socket, server_side=True)
        else:
            server.socket.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1024)
        worker = bot.threading.Thread(target=lambda: server.serve_forever(poll_interval=0.02), daemon=True)
        worker.start()
        try:
            yield f"{'https' if tls else 'http'}://127.0.0.1:{server.server_port}", str(cert) if tls else True
        finally:
            stopped.set()
            server.shutdown()
            server.server_close()
            worker.join(timeout=2)


class WorkflowTests(unittest.TestCase):
    def test_first_poll_and_ready_marker_do_not_wait_for_metadata(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            api = MagicMock()
            service = bot.Bot(api, bot.ACLStore(root / "acl.json", 100))
            entered, release = bot.threading.Event(), bot.threading.Event()
            def metadata():
                entered.set()
                release.wait(3)
            api.configure_commands.side_effect = metadata
            api.call.return_value = [{"update_id": 1}]
            service.handle_update = MagicMock(side_effect=lambda _: service.stop())
            try:
                with patch.object(bot, "READY_PATH", root / "ready.json"), \
                     patch.object(bot, "cleanup_stale_media"), patch.object(service.traffic, "sample"), \
                     patch.object(bot, "load_update_offset", return_value=0), patch.object(bot, "save_update_offset"):
                    service.start()
                self.assertTrue(entered.wait(1))
                service.handle_update.assert_called_once()
                self.assertFalse(release.is_set())
                ready = json.loads((root / "ready.json").read_text())
                self.assertEqual((ready["pid"], ready["instance"], ready["version"]),
                                 (os.getpid(), service.control_instance, bot.APP_VERSION))
                self.assertEqual(api.call.call_args.args[1]["timeout"], 0)
            finally:
                service.stop()
                release.set()
                service.metadata_worker.join(2)
                for worker in service.workers:
                    worker.join(2)
                service.traffic_worker.join(2)
                service.inline_executor.shutdown(wait=True)

    def test_failed_poll_does_not_publish_readiness_or_start_metadata(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            service = bot.Bot(MagicMock(), bot.ACLStore(root / "acl.json", 100))
            service.api.call.side_effect = RuntimeError("unavailable")
            try:
                with patch.object(bot, "READY_PATH", root / "ready.json"), \
                     patch.object(bot, "cleanup_stale_media"), patch.object(service.traffic, "sample"), \
                     patch.object(bot, "load_update_offset", return_value=0), \
                     patch.object(bot.time, "sleep", side_effect=lambda _: service.stop()), \
                     patch.object(bot.LOG, "exception"):
                    service.start()
                self.assertFalse((root / "ready.json").exists())
                service.api.configure_commands.assert_not_called()
            finally:
                service.stop()
                for worker in service.workers:
                    worker.join(2)
                service.traffic_worker.join(2)
                service.inline_executor.shutdown(wait=True)

    def test_duplicate_posts_and_per_user_limit_do_not_consume_quota(self):
        for language in bot.PUBLIC_TEXT:
            with self.subTest(language=language), tempfile.TemporaryDirectory() as folder, \
                 patch.object(bot, "MAX_USER_PENDING", 2), patch.object(bot, "media_disk_available", return_value=True):
                store = bot.ACLStore(Path(folder) / "acl.json", 100)
                for user in (200, 300):
                    store.add(user)
                    store.set_language(user, language)
                service = bot.Bot(MagicMock(), store)
                def send(user, message, author, post):
                    service.handle_update({"message": {"message_id": message, "from": {"id": user},
                        "chat": {"id": user}, "text": f"https://x.com/{author}/status/{post}"}})
                send(200, 1, "one", 123)
                send(200, 2, "another", 123)
                self.assertEqual(service.api.send_message.call_args.args[1], bot.public_text(language, "already_processing"))
                send(200, 3, "one", 124)
                send(200, 4, "one", 125)
                self.assertEqual(service.api.send_message.call_args.args[1], bot.public_text(language, "user_queue_full"))
                send(300, 5, "one", 125)
                self.assertEqual(store.data["users"]["200"]["usage_count"], 2)
                self.assertEqual(store.data["users"]["300"]["usage_count"], 1)
                self.assertEqual(len(store.data["pending_jobs"]), 3)
                service.stop()
                service.inline_executor.shutdown(wait=True)

    def test_confirmed_delivery_stage_survives_restart_without_resending_preview(self):
        with tempfile.TemporaryDirectory() as folder, patch.object(bot, "media_disk_available", return_value=True):
            root = Path(folder)
            store = bot.ACLStore(root / "acl.json", 100)
            job = (100, 42, 100, "https://x.com/example/status/123")
            store.consume(100, job=job)
            tweet = {"id": "123", "text": "example", "media": {"all": [
                {"type": "photo", "url": "https://pbs.twimg.com/test.jpg"}]}}
            def download(_tweet, directory, **_options):
                path = directory / "fxtwitter_1.jpg"
                path.write_bytes(b"image")
                return [path], 0
            service = bot.Bot(MagicMock(), store)
            service.api.send_documents.side_effect = KeyboardInterrupt()
            with patch.object(bot, "TMP_DIR", root), patch.object(bot, "fetch_fxtwitter", return_value=tweet), \
                 patch.object(bot, "download_fxtwitter_media", side_effect=download), \
                 patch.object(bot, "prepare_image", side_effect=lambda path: path):
                with self.assertRaises(KeyboardInterrupt):
                    service.process_url(*job)
                reloaded = bot.ACLStore(root / "acl.json", 100)
                self.assertEqual(reloaded.job_stage(100, 42), "preview")
                replacement = bot.Bot(MagicMock(), reloaded)
                replacement.process_url(*job)
                replacement.api.send_previews.assert_not_called()
                replacement.api.send_documents.assert_called_once()
                self.assertEqual(reloaded.job_stage(100, 42), "documents")
                replacement.api.reset_mock()
                replacement.process_url(*job)
                replacement.api.send_documents.assert_not_called()
                reloaded.finish_job(100, 42)
                self.assertFalse(reloaded.data["job_progress"])
                self.assertEqual(reloaded.data["users"]["100"]["usage_count"], 1)
            for item in (service, replacement):
                item.stop()
                item.inline_executor.shutdown(wait=True)

    def test_invalid_or_orphaned_job_progress_is_rejected(self):
        for progress in ([], {"200:42": "done"}, {"200:43": "preview"}, {"200:42": True}):
            payload = {"pending_jobs": {"200:42": [200, 42, 200, "https://x.com/example/status/123"]},
                       "job_progress": progress}
            with self.subTest(progress=progress), self.assertRaises(ValueError):
                bot.ACLStore.__new__(bot.ACLStore)._apply_state(payload, 1)

    def test_batch_progress_handles_failure_restart_and_revocation(self):
        for mode in ("success", "partial", "preview_restart", "document_restart", "changed", "blocked", "originals_off", "animation"):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                store = bot.ACLStore(root / "acl.json", 100)
                store.set_quota(200, 100)
                job = (200, 42, 200, "https://x.com/example/status/123")
                store.consume(200, job=job)
                paths = [root / f"{i}.jpg" for i in range(20 if mode == "success" else 11)]
                if mode == "animation":
                    paths[0] = paths[0].with_suffix(".gif")
                for path in paths:
                    path.write_bytes(path.name.encode())
                api = MagicMock()
                service = bot.Bot(api, store)
                self.addCleanup(service.stop)
                uploads = []

                def send(_chat, batch, *args, **options):
                    uploads.append((batch, args, options))
                    if len(uploads) == 1 and mode == "blocked":
                        store.set_quota(200, -1)
                    if len(uploads) == 1 and mode == "originals_off":
                        store.toggle_media_preference(200, "originals_enabled")
                    if len(uploads) == 2:
                        if mode == "partial":
                            raise RuntimeError("second batch rejected")
                        if mode in {"preview_restart", "document_restart", "changed"}:
                            raise KeyboardInterrupt()
                    return [{"message_id": len(uploads)}]

                preview = mode not in {"document_restart", "originals_off"}
                if not preview:
                    store.checkpoint_job(200, 42, "preview")
                sender = api.send_previews if preview else api.send_documents
                sender.side_effect = send
                deliver = lambda: service._deliver_media(
                    200, 42, 200, paths, "123", preview=preview, caption="caption", sensitive=True,
                )
                if mode in {"preview_restart", "document_restart", "changed"}:
                    with self.assertRaises(KeyboardInterrupt):
                        deliver()
                    service.acl = bot.ACLStore(root / "acl.json", 100)
                    self.assertEqual(len(service.acl.job_batches(200, 42)), 1)
                    if mode == "changed":
                        paths[0].write_bytes(b"changed")
                    sender.side_effect = None
                    sender.return_value = [{"message_id": 3}]
                    sender.reset_mock()
                    self.assertEqual(deliver(), mode != "changed")
                    if mode == "changed":
                        sender.assert_not_called()
                    elif preview:
                        sender.assert_called_once_with(200, paths[10:], "", parse_mode=None,
                                                       offset=10, tweet_id="123", has_spoiler=True)
                    else:
                        sender.assert_called_once_with(200, paths[10:], offset=10, tweet_id="123")
                elif mode == "partial":
                    self.assertFalse(deliver())
                    api.set_reaction.assert_called_once_with(200, 1, "🙈")
                    api.send_message.assert_called_once_with(
                        200, bot.public_text(store.language(200), "preview_partial"), 42,
                    )
                elif mode in {"success", "animation"}:
                    if mode == "animation":
                        store.toggle_media_preference(200, "spoiler_enabled")
                    self.assertTrue(deliver())
                    count = 11 if mode == "animation" else 2
                    self.assertEqual(len(uploads), count)
                    self.assertEqual([item.args for item in api.set_reaction.call_args_list],
                                     [(200, i, "🙈") for i in range(1, count + 1)])
                    self.assertTrue(all(options.get("has_spoiler", False) == (mode == "success")
                                        for _, _, options in uploads))
                else:
                    self.assertFalse(deliver())
                    sender.assert_called_once()
                self.assertEqual(service.acl.data["users"]["200"]["usage_count"], 1)

    def test_revocation_during_rate_limit_wait_prevents_upload_retry(self):
        api = bot.TelegramAPI("YOUR_API_TOKEN")
        response = MagicMock(status_code=429)
        response.json.return_value = {"ok": False, "parameters": {"retry_after": 1}}
        allowed = MagicMock(side_effect=[True, False])
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "image.jpg"
            path.write_bytes(b"photo")
            token = bot.CURRENT_MEDIA_PERMISSION.set(allowed)
            try:
                with patch.object(api, "session") as session, patch.object(bot.time, "sleep"):
                    session.return_value.post.return_value = response
                    with self.assertRaises(bot.MediaPermissionRevoked):
                        api.send_preview(100, path)
                    session.return_value.post.assert_called_once()
            finally:
                bot.CURRENT_MEDIA_PERMISSION.reset(token)

    def test_extractor_sources_share_one_budget(self):
        clock = [10.0]
        def extract(command, timeout, directory):
            clock[0] += 100
            return subprocess.CompletedProcess(command, 1, "No media")
        with tempfile.TemporaryDirectory() as folder, patch.object(bot.time, "monotonic", side_effect=lambda: clock[0]), \
             patch.object(bot.shutil, "disk_usage", return_value=MagicMock(free=10**12)), \
             patch.object(bot, "media_files", return_value=[]), patch.object(bot, "COOKIES_PATH") as cookies, \
             patch.object(bot, "run_command", side_effect=extract) as command:
            cookies.exists.return_value = True
            bot.download_media("https://x.com/example/status/123", Path(folder))
        self.assertEqual([call.kwargs["timeout"] for call in command.call_args_list], [240, 140, 40])

    def test_metadata_and_direct_http_cannot_restart_an_exhausted_fetch_budget(self):
        token = bot.CURRENT_FETCH_DEADLINE.set(100)
        try:
            with patch.object(bot.time, "monotonic", return_value=96):
                self.assertEqual(bot.media_http_timeout(), (2, 2))
            with patch.object(bot.time, "monotonic", return_value=101), \
                 patch.object(bot, "http_session") as session, patch.object(bot.LOG, "exception") as exception:
                self.assertIsNone(bot.fetch_fxtwitter("https://x.com/example/status/123"))
                exception.assert_called_once_with("FxTwitter fallback failed")
                self.assertEqual(bot.fetch_tweet_text("https://x.com/example/status/123"), ("", "", ""))
                session.return_value.get.assert_not_called()
        finally:
            bot.CURRENT_FETCH_DEADLINE.reset(token)

    def test_unsupported_extractor_does_not_repeat_with_cookies(self):
        with tempfile.TemporaryDirectory() as folder, patch.object(bot, "media_files", return_value=[]), \
             patch.object(bot.shutil, "disk_usage", return_value=MagicMock(free=10**12)), \
             patch.object(bot, "COOKIES_PATH") as cookies, patch.object(bot, "run_command") as command:
            cookies.exists.return_value = True
            command.return_value = subprocess.CompletedProcess([], 1, "Unsupported URL")
            bot.download_media("https://x.com/example/status/123", Path(folder))
        self.assertEqual(command.call_count, 2)
        self.assertTrue(all("--cookies" not in call.args[0] for call in command.call_args_list))

    def test_selective_recovery_is_one_gallery_pass(self):
        with tempfile.TemporaryDirectory() as folder, patch.object(bot, "media_files", return_value=[]), \
             patch.object(bot.shutil, "disk_usage", return_value=MagicMock(free=10**12)), \
             patch.object(bot, "run_command", return_value=subprocess.CompletedProcess([], 1, "No media")) as command:
            bot.download_media("https://x.com/example/status/123", Path(folder), allow_cookies=False, indices={2, 4})
        command.assert_called_once()
        arguments = command.call_args.args[0]
        self.assertIn("--gallery-dl", arguments)
        self.assertEqual(arguments[arguments.index("--range") + 1], "2,4")

    def test_partial_recovery_preserves_source_order_and_completed_files(self):
        tweet = {"id": "123", "text": "example", "media": {"all": [
            {"type": "photo", "url": f"https://pbs.twimg.com/{index}.jpg"} for index in range(3)]}}
        with tempfile.TemporaryDirectory() as folder, patch.object(bot, "media_disk_available", return_value=True):
            root = Path(folder)
            service = bot.Bot(MagicMock(), bot.ACLStore(root / "acl.json", 100))
            def download(_tweet, directory, **_options):
                files = [directory / f"fxtwitter_{index}.jpg" for index in (1, 3)]
                for path in files: path.write_bytes(b"original")
                return files, 0
            def recover(url, directory, **options):
                self.assertEqual(options["indices"], {2})
                path = directory / "123_2.jpg"
                path.write_bytes(b"recovered")
                return [path], "gallery-dl", False
            with patch.object(bot, "TMP_DIR", root), patch.object(bot, "fetch_fxtwitter", return_value=tweet), \
                 patch.object(bot, "download_fxtwitter_media", side_effect=download), \
                 patch.object(bot, "download_media", side_effect=recover) as fallback, \
                 patch.object(bot, "prepare_image", side_effect=lambda path: path):
                service.process_url(100, 42, 100, "https://x.com/example/status/123")
            self.assertEqual([path.name for path in service.api.send_previews.call_args.args[1]],
                             ["fxtwitter_1.jpg", "123_2.jpg", "fxtwitter_3.jpg"])
            fallback.assert_called_once()
            service.api.send_message.assert_not_called()
            service.stop()
            service.inline_executor.shutdown(wait=True)

    def test_deploy_readiness_rejects_stale_or_mismatched_markers(self):
        import re
        script = (Path(__file__).parent / "deploy.sh").read_text()
        check = re.search(r"wait_for_readiness\(\).*?<<'PY'\n(.*?)\nPY", script, re.S).group(1)
        check = check.replace("+ 90", "+ 0.05").replace("time.sleep(0.2)", "time.sleep(0.001)")
        prefix = ("import subprocess\nsubprocess.check_output=lambda *a,**k: "
                  "'MainPID=123\\nInvocationID=abc\\nActiveState=active\\n'\n")
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "ready.json"
            valid = {"pid": 123, "instance": "abc", "version": bot.APP_VERSION}
            for changes in ({}, {"pid": 122}, {"instance": "old"}, {"version": "0.0.0"}):
                path.write_text(json.dumps(dict(valid, **changes)))
                result = subprocess.run([sys.executable, "-", str(path), bot.APP_VERSION, "test.service"],
                                        input=prefix + check, capture_output=True, text=True, timeout=5)
                self.assertEqual(result.returncode == 0, not changes, result.stderr)

    def test_bootstrap_without_token_keeps_waiting_but_configured_bot_must_be_ready(self):
        bash = shutil.which("bash") or str(Path(os.environ.get("ProgramFiles", "")) / "Git/bin/bash.exe")
        if not Path(bash).is_file():
            self.skipTest("Bash is required")
        script = (Path(__file__).parent / "deploy.sh").read_text()
        checks = "config_status=" + script.split("\nconfig_status=", 1)[1].split("# Health checks passed", 1)[0]
        checks = checks.replace("/usr/local/sbin/x-tweet-bot-config status", "config_status")
        for configured in (False, True):
            status = "configured" if configured else "not configured"
            prefix = ("set -e\nSERVICE=test.service\n"
                      "systemctl() { if [[ $1 == show ]]; then printf '123\\n'; fi; }\n"
                      f"config_status() {{ printf 'token={status}\\n'; }}\n"
                      "wait_for_readiness() { printf 'ready_called\\n'; return 7; }\n")
            result = subprocess.run([bash, "-c", prefix + checks], capture_output=True, text=True, timeout=5)
            self.assertEqual(result.returncode, 7 if configured else 0, result.stderr)
            self.assertEqual("ready_called" in result.stdout, configured)

    def test_recovery_updates_only_the_recovered_oversized_item(self):
        tweet = {"id": "123", "text": "example", "media": {"all": [
            {"type": "photo", "url": "https://pbs.twimg.com/1.jpg"},
            {"type": "video", "url": "https://video.twimg.com/2.mp4"},
            {"type": "video", "url": "https://video.twimg.com/3.mp4"}]}}
        with tempfile.TemporaryDirectory() as folder, patch.object(bot, "media_disk_available", return_value=True):
            root = Path(folder)
            service = bot.Bot(MagicMock(), bot.ACLStore(root / "acl.json", 100))
            def download(_tweet, directory, *, outcomes):
                outcomes.update({1: "ok", 2: "oversized", 3: "failed"})
                photo = directory / "fxtwitter_1.jpg"
                photo.write_bytes(b"photo")
                return [photo], 1
            def recover(url, directory, **options):
                self.assertEqual(options["indices"], {2, 3})
                video = directory / "123_2.mp4"
                video.write_bytes(b"video")
                duplicate = directory / "123_2.mov"
                duplicate.write_bytes(b"duplicate")
                return [video, duplicate], "gallery-dl", False
            with patch.object(bot, "TMP_DIR", root), patch.object(bot, "fetch_fxtwitter", return_value=tweet), \
                 patch.object(bot, "download_fxtwitter_media", side_effect=download), \
                 patch.object(bot, "download_media", side_effect=recover), \
                 patch.object(bot, "prepare_image", side_effect=lambda path: path):
                service.process_url(100, 42, 100, "https://x.com/example/status/123")
            service.api.send_message.assert_called_once_with(100, bot.public_text("zh", "media_skipped"))
            service.stop()
            service.inline_executor.shutdown(wait=True)


class ReliabilityTests(unittest.TestCase):
    def test_stalled_upload_is_interrupted_at_wall_clock_deadline(self):
        for tls in (False, True):
            if tls and not shutil.which("openssl"):
                continue  # HTTPS is also exercised on the deployment platform.
            with self.subTest(tls=tls), stalled_http_server(tls) as (url, verify), \
                 patch.object(bot, "NETWORK_TIMEOUT_SECONDS", 0.15):
                with bot.requests.Session() as session:
                    session.trust_env = False
                    session.mount("https://" if tls else "http://", bot.DeadlineAdapter())
                    self.assertEqual(session.get(url + "/ok", timeout=(2, 2), verify=verify).content, b"ok")
                    start = bot.time.monotonic()
                    with self.assertRaises(bot.NetworkTimeout):
                        session.post(url, data=io.BytesIO(b"x" * (8 * 1024 * 1024)), timeout=(2, 2), verify=verify)
                    self.assertLess(bot.time.monotonic() - start, 1.5)

    def test_slow_trickle_response_cannot_reset_request_deadline(self):
        for stream in (False, True):
            with self.subTest(stream=stream), stalled_http_server() as (url, verify), patch.object(bot, "NETWORK_TIMEOUT_SECONDS", 0.15):
                with bot.requests.Session() as session:
                    session.trust_env = False
                    session.mount("http://", bot.DeadlineAdapter())
                    start = bot.time.monotonic()
                    with self.assertRaises(bot.NetworkTimeout):
                        with session.get(url, timeout=(2, 2), stream=stream, verify=verify) as response:
                            list(response.iter_content(1024))
                    self.assertLess(bot.time.monotonic() - start, 1.5)

    def test_session_remains_usable_after_timeout(self):
        with stalled_http_server() as (url, _verify), patch.object(bot, "NETWORK_TIMEOUT_SECONDS", 0.15):
            with bot.requests.Session() as session:
                session.trust_env = False
                session.mount("http://", bot.DeadlineAdapter())
                with self.assertRaises(bot.NetworkTimeout):
                    session.get(url, timeout=(2, 2))
                self.assertEqual(session.get(url + "/ok", timeout=(2, 2)).content, b"ok")

    def test_parallel_download_timeout_cancels_peers_and_queued_items(self):
        tweet = {"media": {"all": [{"type": "photo", "url": f"https://pbs.twimg.com/media/{n}.jpg"}
                                    for n in range(4)]}}
        with tempfile.TemporaryDirectory() as directory, stalled_http_server() as (url, _verify), \
             patch.object(bot, "NETWORK_TIMEOUT_SECONDS", 2), \
             patch.object(bot, "MIN_FREE_DISK_BYTES", 0):
            started = []
            def response(media_url, timeout):
                started.append(media_url)
                # The peer has a longer deadline; it must be cancelled early.
                request_timeout = (0.05, 0.1) if media_url.endswith("0.jpg?name=orig") else (1, 1)
                return bot.http_session().get(url, timeout=request_timeout, stream=True)
            with patch.object(bot, "trusted_twimg_response", side_effect=response):
                start = bot.time.monotonic()
                with self.assertRaises(bot.NetworkTimeout):
                    bot.download_fxtwitter_media(tweet, Path(directory))
                self.assertLess(bot.time.monotonic() - start, 1.5)
                self.assertLessEqual(len(started), 2)

    def test_network_timeout_does_not_expose_underlying_request_url(self):
        import traceback
        deadline = bot.RequestDeadline(60)
        try:
            deadline.expires = 0
            try:
                raise bot.requests.ConnectionError("https://api.telegram.org/botYOUR_API_TOKEN/sendVideo")
            except bot.requests.RequestException:
                with self.assertRaises(bot.NetworkTimeout) as raised:
                    deadline.check()
            self.assertTrue(raised.exception.__suppress_context__)
            self.assertNotIn("YOUR_API_TOKEN", "".join(traceback.format_exception(raised.exception)))
        finally:
            deadline.close()

    def test_parallel_timeout_also_interrupts_peer_dns_resolution(self):
        tweet = {"media": {"all": [{"type": "photo", "url": f"https://pbs.twimg.com/media/{n}.jpg"}
                                    for n in range(2)]}}
        with tempfile.TemporaryDirectory() as directory, stalled_http_server() as (url, _verify), \
             patch.object(bot, "NETWORK_TIMEOUT_SECONDS", 2), \
             patch.object(bot, "DNS_LOOKUP_SCRIPT", "import time; time.sleep(5)"), \
             patch.object(bot, "MIN_FREE_DISK_BYTES", 0):
            def response(media_url, timeout):
                if media_url.endswith("0.jpg?name=orig"):
                    return bot.http_session().get(url, timeout=(0.05, 0.1), stream=True)
                session = bot.http_session()
                session.trust_env = False
                return session.get("http://slow-dns.invalid/", timeout=(1, 1), stream=True)
            with patch.object(bot, "trusted_twimg_response", side_effect=response):
                start = bot.time.monotonic()
                with self.assertRaises(bot.NetworkTimeout):
                    bot.download_fxtwitter_media(tweet, Path(directory))
                self.assertLess(bot.time.monotonic() - start, 1.5)

    @unittest.skipUnless(shutil.which("openssl"), "TLS test needs openssl")
    def test_tls_response_close_connection_is_interrupted(self):
        with stalled_http_server(tls=True) as (url, verify), patch.object(bot, "NETWORK_TIMEOUT_SECONDS", 0.2):
            with bot.requests.Session() as session:
                session.trust_env = False
                session.mount("https://", bot.DeadlineAdapter())
                start = bot.time.monotonic()
                with self.assertRaises(bot.NetworkTimeout):
                    with session.get(url, timeout=(2, 2), stream=True, verify=verify) as response:
                        list(response.iter_content(1024))
                self.assertLess(bot.time.monotonic() - start, 1.5)

    def test_dns_deadline_reaps_resolver_without_leaving_worker_blocked(self):
        children = []
        original_popen = bot.subprocess.Popen
        def popen(*args, **kwargs):
            child = original_popen(*args, **kwargs)
            children.append(child)
            return child
        with patch.object(bot, "DNS_LOOKUP_SCRIPT", "import time; time.sleep(5)"), \
             patch.object(bot.subprocess, "Popen", side_effect=popen), \
             patch.object(bot, "NETWORK_TIMEOUT_SECONDS", 0.15), bot.requests.Session() as session:
            session.trust_env = False
            session.mount("http://", bot.DeadlineAdapter())
            start = bot.time.monotonic()
            with self.assertRaises(bot.NetworkTimeout):
                session.get("http://slow-dns.invalid/", timeout=(2, 2))
            self.assertLess(bot.time.monotonic() - start, 1.5)
        self.assertTrue(children)
        self.assertTrue(all(child.poll() is not None for child in children))

    def test_tls_handshake_is_interrupted_before_connection_is_ready(self):
        stopped = bot.threading.Event()
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            listener.listen()
            def accept():
                with listener.accept()[0]:
                    stopped.wait(3)
            worker = bot.threading.Thread(target=accept, daemon=True)
            worker.start()
            try:
                with patch.object(bot, "NETWORK_TIMEOUT_SECONDS", 0.15), bot.requests.Session() as session:
                    session.trust_env = False
                    session.mount("https://", bot.DeadlineAdapter())
                    start = bot.time.monotonic()
                    with self.assertRaises(bot.NetworkTimeout):
                        session.get(f"https://127.0.0.1:{listener.getsockname()[1]}", timeout=(2, 2))
                    self.assertLess(bot.time.monotonic() - start, 1.5)
            finally:
                stopped.set()
                worker.join(timeout=2)

    def test_extractor_total_timeout_retains_its_separate_limit(self):
        with tempfile.TemporaryDirectory() as directory:
            start = bot.time.monotonic()
            with self.assertRaises(subprocess.TimeoutExpired):
                bot.run_command([sys.executable, "-c", "import time; time.sleep(5)"], timeout=0.15, directory=Path(directory))
            self.assertLess(bot.time.monotonic() - start, 1.5)

    def test_extractor_allows_multiple_healthy_transfers_beyond_one_deadline(self):
        with tempfile.TemporaryDirectory() as directory, stalled_http_server() as (url, _verify), \
             patch.object(bot, "NETWORK_TIMEOUT_SECONDS", 0.3):
            script = ("import requests,video_downloader; video_downloader.install_network_deadlines(); "
                      f"[requests.get({url + '/step'!r}, timeout=2) for _ in range(3)]; print('done')")
            result = bot.run_command([sys.executable, "-c", script], timeout=8, directory=Path(directory))
            self.assertEqual(result.returncode, 0)
            self.assertIn("done", result.stdout)

    def test_extractor_timeout_ends_job_instead_of_retrying_another_source(self):
        for library in ("requests", "yt_dlp"):
            with self.subTest(library=library), tempfile.TemporaryDirectory() as directory, \
                 stalled_http_server() as (url, _verify), patch.object(bot, "NETWORK_TIMEOUT_SECONDS", 0.2):
                operation = (f"requests.get({url!r}, timeout=5).content" if library == "requests" else
                             f"yt_dlp.YoutubeDL().urlopen({url!r}).read()")
                script = ("import requests,yt_dlp,video_downloader; video_downloader.install_network_deadlines(); " + operation)
                with self.assertRaises(bot.NetworkTimeout):
                    bot.run_command([sys.executable, "-c", script], timeout=8, directory=Path(directory))

    def test_extractor_streams_finish_without_stale_timers(self):
        for library in ("requests", "yt_dlp"):
            with self.subTest(library=library), tempfile.TemporaryDirectory() as directory, \
                 stalled_http_server() as (url, _verify), patch.object(bot, "NETWORK_TIMEOUT_SECONDS", 0.3):
                operation = (f"with requests.get({url + '/ok'!r}, stream=True) as response:\n"
                             "    list(response.iter_content(1))\n" if library == "requests" else
                             f"with yt_dlp.YoutubeDL().urlopen({url + '/ok'!r}) as response:\n"
                             "    response.read()\n")
                script = ("import requests,yt_dlp,time,video_downloader\n"
                          "video_downloader.install_network_deadlines()\n" + operation +
                          "time.sleep(0.5)\nprint('done')")
                result = bot.run_command([sys.executable, "-c", script], timeout=8, directory=Path(directory))
                self.assertEqual(result.returncode, 0)
                self.assertIn("done", result.stdout)

    def test_extractor_dns_deadline_also_stops_child(self):
        with tempfile.TemporaryDirectory() as directory, patch.object(bot, "NETWORK_TIMEOUT_SECONDS", 0.15):
            script = ("import socket,time,requests,video_downloader\n"
                      "video_downloader.install_network_deadlines()\n"
                      "socket.getaddrinfo=lambda *a,**k: time.sleep(5)\n"
                      "session=requests.Session(); session.trust_env=False\n"
                      "session.get('http://slow-dns.invalid', timeout=5)\n")
            with self.assertRaises(bot.NetworkTimeout):
                bot.run_command([sys.executable, "-c", script], timeout=8, directory=Path(directory))

    def test_extractor_error_response_body_is_still_bounded(self):
        with tempfile.TemporaryDirectory() as directory, stalled_http_server() as (url, _verify), \
             patch.object(bot, "NETWORK_TIMEOUT_SECONDS", 0.2):
            script = ("import yt_dlp,video_downloader\n"
                      "from yt_dlp.networking.exceptions import HTTPError\n"
                      "video_downloader.install_network_deadlines()\n"
                      f"try: yt_dlp.YoutubeDL().urlopen({url + '/error'!r})\n"
                      "except HTTPError as error: error.response.read()\n")
            with self.assertRaises(bot.NetworkTimeout):
                bot.run_command([sys.executable, "-c", script], timeout=8, directory=Path(directory))

    def test_zero_length_read_does_not_cancel_extractor_deadline(self):
        with tempfile.TemporaryDirectory() as directory, stalled_http_server() as (url, _verify), \
             patch.object(bot, "NETWORK_TIMEOUT_SECONDS", 0.2):
            script = ("import yt_dlp,video_downloader\n"
                      "video_downloader.install_network_deadlines()\n"
                      f"response=yt_dlp.YoutubeDL().urlopen({url!r})\n"
                      "response.read(0)\nresponse.read()\n")
            with self.assertRaises(bot.NetworkTimeout):
                bot.run_command([sys.executable, "-c", script], timeout=8, directory=Path(directory))

    def test_deadline_closes_its_duplicate_but_preserves_reusable_socket(self):
        with socket.socket() as connection:
            deadline = bot.RequestDeadline(60)
            deadline.track(connection, duplicate=True)
            duplicates = list(deadline.owned_sockets)
            deadline.close()
            self.assertGreaterEqual(connection.fileno(), 0)
            self.assertTrue(all(item.fileno() == -1 for item in duplicates))

    @unittest.skipIf(os.name == "nt", "process-group cleanup is verified on Linux")
    def test_extractor_timeout_kills_downloader_descendants(self):
        with tempfile.TemporaryDirectory() as directory:
            pid_path = Path(directory) / "child.pid"
            script = ("import subprocess,sys,os,time\n"
                      "child=subprocess.Popen([sys.executable,'-c','import time; time.sleep(30)'])\n"
                      f"open({str(pid_path)!r},'w').write(str(child.pid))\n"
                      "os._exit(124)\n")
            with self.assertRaises(bot.NetworkTimeout):
                bot.run_command([sys.executable, "-c", script], timeout=8, directory=Path(directory))
            child = int(pid_path.read_text())
            state = Path(f"/proc/{child}/stat")
            deadline = bot.time.monotonic() + 1
            while True:
                try:
                    running = state.read_text().split()[2] != "Z"
                except FileNotFoundError:
                    running = False
                if not running or bot.time.monotonic() >= deadline:
                    break
                bot.time.sleep(0.01)  # SIGKILL delivery is asynchronous.
            self.assertFalse(running)

    def test_gallery_entry_does_not_apply_video_size_wrapper_twice(self):
        script = ("import types,yt_dlp,runpy,sys\n"
                  "from unittest.mock import MagicMock\n"
                  "gallery_dl=types.ModuleType('gallery_dl')\n"
                  "gallery_dl.main=MagicMock(return_value=7)\n"
                  "sys.modules['gallery_dl']=gallery_dl\n"
                  "original=yt_dlp.YoutubeDL\n"
                  f"sys.argv=[{str(Path(video_downloader.__file__))!r},'--gallery-dl']\n"
                  "try: runpy.run_path(sys.argv[0],run_name='__main__')\n"
                  "except SystemExit as error: assert error.code==7\n"
                  "gallery_dl.main.assert_called_once()\n"
                  "assert yt_dlp.YoutubeDL is original\n")
        result = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, timeout=10)
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_downloader_is_independent_and_shares_only_exit_code_protocol(self):
        result = subprocess.run([sys.executable, "-c",
                                 "import sys,video_downloader; assert 'bot' not in sys.modules; "
                                 "print(video_downloader.NETWORK_TIMEOUT_EXIT_CODE)"],
                                capture_output=True, text=True, timeout=10)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(int(result.stdout), bot.NETWORK_TIMEOUT_EXIT_CODE)

    @unittest.skipUnless(shutil.which("ffmpeg"), "entrypoint media test needs FFmpeg")
    def test_extractor_entrypoints_download_original_media(self):
        import functools
        from http.server import SimpleHTTPRequestHandler
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            bot.Image.new("RGB", (4, 4), "red").save(root / "image.jpg")
            subprocess.run(["ffmpeg", "-v", "error", "-f", "lavfi", "-i", "color=size=64x64:rate=1",
                            "-t", "1", "-c:v", "libx264", str(root / "clip.mp4")], check=True, timeout=15)
            class Handler(SimpleHTTPRequestHandler):
                def log_message(self, *args): pass
            server = ThreadingHTTPServer(("127.0.0.1", 0), functools.partial(Handler, directory=directory))
            worker = bot.threading.Thread(target=server.serve_forever, daemon=True)
            worker.start()
            try:
                for gallery, source in ((True, "image.jpg"), (False, "clip.mp4")):
                    with self.subTest(gallery=gallery):
                        output = root / ("gallery" if gallery else "video")
                        output.mkdir()
                        url = f"http://127.0.0.1:{server.server_port}/{source}"
                        options = (["--gallery-dl", "--ignore-config", "--directory", str(output),
                                    "--filename", "{filename}.{extension}", url] if gallery else
                                   ["--no-config", "--no-playlist", "--proxy", "", "--output", str(output / "clip.mp4"), url])
                        result = bot.run_command([sys.executable, str(Path(video_downloader.__file__)), *options],
                                                 timeout=15, directory=output)
                        self.assertEqual(result.returncode, 0, result.stdout[-1500:])
                        files = bot.media_files(output)
                        self.assertEqual(len(files), 1, result.stdout[-1500:])
                        self.assertEqual(files[0].read_bytes(), (root / source).read_bytes())
            finally:
                server.shutdown()
                server.server_close()
                worker.join(timeout=2)

    def test_timed_out_job_notifies_in_all_languages_and_releases_next_job(self):
        for language in bot.PUBLIC_TEXT:
            with self.subTest(language=language), tempfile.TemporaryDirectory() as directory:
                store = bot.ACLStore(Path(directory) / "acl.json", 100)
                store.add(200)
                store.set_language(200, language)
                jobs = [(200, n, 200, "https://x.com/test/status/123") for n in (42, 43)]
                for job in jobs:
                    store.consume(200, job=job)
                service = bot.Bot(MagicMock(), store)
                service.process_url = MagicMock(side_effect=[bot.NetworkTimeout("test"), None])
                service.workers[0].start()
                deadline = bot.time.monotonic() + 2
                while service.jobs.unfinished_tasks and bot.time.monotonic() < deadline:
                    bot.time.sleep(0.01)
                service.stop()
                service.workers[0].join(timeout=2)
                service.inline_executor.shutdown(wait=True)
                self.assertEqual(service.jobs.unfinished_tasks, 0)
                self.assertFalse(store.data["pending_jobs"])
                self.assertEqual(store.data["users"]["200"]["usage_count"], 2)
                service.api.send_message.assert_called_once_with(
                    200, bot.public_text(language, "network_timeout"), 42, timeout=(2, 3))
                self.assertEqual(service.process_url.call_count, 2)
                self.assertEqual(service.api.set_reaction.call_count, 2)

    def test_undeliverable_timeout_notice_does_not_keep_job_pending(self):
        with tempfile.TemporaryDirectory() as directory:
            store = bot.ACLStore(Path(directory) / "acl.json", 100)
            store.consume(100, job=(100, 42, 100, "https://x.com/test/status/123"))
            api = MagicMock()
            api.send_message.side_effect = RuntimeError("network unavailable")
            service = bot.Bot(api, store)
            service.process_url = MagicMock(side_effect=bot.NetworkTimeout("test"))
            service.workers[0].start()
            deadline = bot.time.monotonic() + 2
            while service.jobs.unfinished_tasks and bot.time.monotonic() < deadline:
                bot.time.sleep(0.01)
            service.stop()
            service.workers[0].join(timeout=2)
            service.inline_executor.shutdown(wait=True)
            self.assertFalse(store.data["pending_jobs"])
            self.assertEqual(service.jobs.unfinished_tasks, 0)
            api.send_message.assert_called_once()

    def test_timeout_notice_does_not_sleep_or_retry_on_rate_limit(self):
        api = bot.TelegramAPI("YOUR_API_TOKEN")
        response = MagicMock(status_code=429)
        response.json.return_value = {"ok": False, "parameters": {"retry_after": 30}}
        session = MagicMock()
        session.post.return_value = response
        with patch.object(api, "session", return_value=session), patch.object(bot.time, "sleep") as sleep:
            with self.assertRaises(bot.TelegramAPIError):
                api.send_message(100, "timeout", timeout=(2, 3))
        sleep.assert_not_called()
        session.post.assert_called_once()

    def test_timeout_during_shutdown_is_finalized_without_replay(self):
        with tempfile.TemporaryDirectory() as directory:
            store = bot.ACLStore(Path(directory) / "acl.json", 100)
            store.consume(100, job=(100, 42, 100, "https://x.com/test/status/123"))
            service = bot.Bot(MagicMock(), store)
            def process(*_args):
                service.stop()
                raise bot.NetworkTimeout("test")
            service.process_url = process
            service.workers[0].start()
            service.workers[0].join(timeout=2)
            service.inline_executor.shutdown(wait=True)
            self.assertFalse(service.workers[0].is_alive())
            self.assertEqual(service.jobs.unfinished_tasks, 0)
            self.assertFalse(store.data["pending_jobs"])
            service.api.send_message.assert_not_called()

    def test_preview_timeout_cleans_temporary_files_and_does_not_send_originals(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            store = bot.ACLStore(root / "acl.json", 100)
            service = bot.Bot(MagicMock(), store)
            service.api.send_previews.side_effect = bot.NetworkTimeout("test")
            def download(_tweet, destination, **_options):
                path = destination / "image.jpg"
                path.write_bytes(b"image")
                return [path], 0
            tweet = {"id": "123", "text": "test", "media": {"all": [
                {"type": "photo", "url": "https://pbs.twimg.com/test.jpg"}]}}
            with patch.object(bot, "TMP_DIR", root), patch.object(bot, "media_disk_available", return_value=True), \
                 patch.object(bot, "fetch_fxtwitter", return_value=tweet), \
                 patch.object(bot, "download_fxtwitter_media", side_effect=download), \
                 patch.object(bot, "prepare_image", side_effect=lambda path: path):
                with self.assertRaises(bot.NetworkTimeout):
                    service.process_url(100, 42, 100, "https://x.com/test/status/123")
            service.api.send_documents.assert_not_called()
            service.api.send_message.assert_not_called()
            self.assertFalse(list(root.glob("tweet-*")))
            service.stop()
            service.inline_executor.shutdown(wait=True)

    def test_document_timeout_does_not_fall_back_to_another_send(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            service = bot.Bot(MagicMock(), bot.ACLStore(root / "acl.json", 100))
            service.api.send_documents.side_effect = bot.NetworkTimeout("test")
            tweet = {"id": "123", "text": "test", "media": {"all": [
                {"type": "photo", "url": "https://pbs.twimg.com/media/test.jpg"}]}}
            def download(_tweet, destination, **_options):
                path = destination / "photo.jpg"
                path.write_bytes(b"photo")
                return [path], 0
            with patch.object(bot, "TMP_DIR", root), patch.object(bot, "media_disk_available", return_value=True), \
                 patch.object(bot, "fetch_fxtwitter", return_value=tweet), \
                 patch.object(bot, "download_fxtwitter_media", side_effect=download), \
                 patch.object(bot, "prepare_image", side_effect=lambda path: path):
                with self.assertRaises(bot.NetworkTimeout):
                    service.process_url(100, 42, 100, "https://x.com/test/status/123")
            service.api.send_documents.assert_called_once()
            service.api.send_message.assert_not_called()
            self.assertFalse(list(root.glob("tweet-*")))
            service.stop()
            service.inline_executor.shutdown(wait=True)

    def test_message_reaction_follows_durable_job_lifecycle_and_recovery(self):
        for restored, failed in ((False, False), (False, True), (True, False), (True, True)):
            with self.subTest(restored=restored, failed=failed), tempfile.TemporaryDirectory() as folder:
                path = Path(folder) / "acl.json"
                store = bot.ACLStore(path, 100)
                store.add(200)
                store.toggle_media_preference(200, "holiday_enabled")
                job = (200, 42, 200, "https://x.com/test/status/123")
                if restored:
                    self.assertTrue(store.consume(200, job=job)[0])
                    store = bot.ACLStore(path, 100)
                api = MagicMock()
                reaction_api = bot.TelegramAPI("YOUR_API_TOKEN")
                reaction_api.call = MagicMock(side_effect=RuntimeError("reaction unavailable"))
                service = bot.Bot(api, store)
                events = []
                def reaction(chat_id, message_id, emoji=None):
                    self.assertEqual((chat_id, message_id), (200, 42))
                    if emoji == "👀":
                        self.assertTrue(bot.ACLStore(path, 100).data["pending_jobs"])
                        self.assertEqual(store.data["users"]["200"]["usage_count"], 1)
                        self.assertTrue(service.jobs.empty())
                    reaction_api.set_reaction(chat_id, message_id, emoji)
                    events.append(("reaction", emoji))
                def process(*args):
                    self.assertEqual(args, job)
                    events.append(("process", None))
                    if failed:
                        raise RuntimeError("test failure")
                finish = store.finish_job
                def finish_job(*args):
                    events.append(("finish", None))
                    finish(*args)
                api.set_reaction.side_effect = reaction
                service.process_url = process
                with patch.object(store, "finish_job", side_effect=finish_job), \
                     patch.object(bot, "media_disk_available", return_value=True):
                    if not restored:
                        update = {"message": {"message_id": 42, "from": {"id": 200},
                                              "chat": {"id": 200}, "text": job[3]}}
                        service.handle_update(update)
                        service.handle_update(update)
                    service.worker.start()
                    try:
                        deadline = bot.time.monotonic() + 3
                        while service.jobs.unfinished_tasks and bot.time.monotonic() < deadline:
                            bot.time.sleep(0.01)
                        self.assertEqual(service.jobs.unfinished_tasks, 0)
                    finally:
                        service.stop()
                        service.worker.join(2)
                        service.inline_executor.shutdown(wait=True)
                expected = [] if restored else [("reaction", "👀")]
                self.assertEqual(events, expected + [("process", None), ("reaction", None), ("finish", None)])
                self.assertFalse(store.data["pending_jobs"])
                self.assertEqual(store.data["users"]["200"]["usage_count"], 1)
                if failed:
                    api.send_message.assert_called_once_with(200, bot.public_text("zh", "failed"), 42, timeout=(2, 3))
                else:
                    api.send_message.assert_not_called()

    def test_rejected_or_unpersisted_jobs_do_not_show_working_reaction(self):
        for reason, language in ((reason, language) for reason in
                ("unauthorized", "banned", "paused", "quota", "queue", "disk", "storage")
                for language in bot.PUBLIC_TEXT):
            with self.subTest(reason=reason, language=language), tempfile.TemporaryDirectory() as folder:
                store = bot.ACLStore(Path(folder) / "acl.json", 100)
                if reason != "unauthorized":
                    store.add(200)
                store.set_language(200, language)
                if reason == "banned":
                    store.ban(200)
                if reason == "paused":
                    store.toggle_external_access(100)
                if reason == "quota":
                    store.set_quota(200, 1)
                    store.consume(200)
                service = bot.Bot(MagicMock(), store)
                original = store.consume
                def consume(*args, **kwargs):
                    if reason == "storage":
                        raise OSError("test storage failure")
                    return original(*args, **kwargs)
                with patch.object(bot, "media_disk_available", return_value=reason != "disk"), \
                     patch.object(service.jobs, "qsize", return_value=bot.MAX_QUEUE if reason == "queue" else 0), \
                     patch.object(store, "consume", side_effect=consume):
                    update = {"message": {"message_id": 42, "from": {"id": 200}, "chat": {"id": 200},
                                          "text": "https://x.com/test/status/123"}}
                    if reason == "storage":
                        with self.assertRaises(OSError):
                            service.handle_update(update)
                    else:
                        service.handle_update(update)
                service.api.set_reaction.assert_not_called()
                if reason == "unauthorized":
                    service.api.send_message.assert_called_once_with(200, bot.access_request_text(200, language),
                                                                     42, bot.application_keyboard(language))
                elif reason in {"banned", "storage"}:
                    service.api.send_message.assert_not_called()
                else:
                    key = "service_paused" if reason == "paused" else "quota" if reason == "quota" else "queue_full"
                    service.api.send_message.assert_called_once_with(200, bot.public_text(language, key, used=1, limit=1), 42)
                self.assertFalse(store.data["pending_jobs"])
                self.assertTrue(service.jobs.empty())
                service.inline_executor.shutdown(wait=True)

    def test_invalid_messages_react_without_charging_or_interfering_with_management(self):
        with tempfile.TemporaryDirectory() as folder:
            store = bot.ACLStore(Path(folder) / "acl.json", 100)
            store.add(200)
            service = bot.Bot(MagicMock(), store)
            try:
                for language in bot.PUBLIC_TEXT:
                    store.set_language(200, language)
                    for content in ({"text": "hello"}, {"text": "https://example.com/"},
                                    {"text": "https://www.pixiv.net/artworks/123456"},
                                    {"photo": [{"file_id": "test"}]}, {"sticker": {"file_id": "test"}},
                                    {"voice": {"file_id": "test"}}, {"document": {"file_id": "test"}}):
                        with self.subTest(language=language, content=content):
                            service.api.reset_mock()
                            service.handle_update({"message": {"message_id": 42, "from": {"id": 200},
                                                               "chat": {"id": 200}, **content}})
                            service.api.set_reaction.assert_called_once_with(200, 42, "🤔")
                            if "document" in content:
                                service.api.send_message.assert_called_once_with(200, bot.public_text(language, "url_only"),
                                    42, bot.start_keyboard(language, False, True))
                            else:
                                service.api.send_message.assert_called_once_with(200, bot.public_text(language, "url_only"), 42)
                            self.assertEqual(store.data["users"]["200"]["usage_count"], 0)
                            self.assertFalse(store.data["pending_jobs"])
                            self.assertTrue(service.jobs.empty())
                service.api.reset_mock()
                for user_id in (100, 200):
                    for text in ("/start", "/help"):
                        service.handle_update({"message": {"message_id": 43, "from": {"id": user_id},
                                                           "chat": {"id": user_id}, "text": text}})
                service.pending_user_searches.add(100)
                service.handle_update({"message": {"message_id": 44, "from": {"id": 100},
                                                   "chat": {"id": 100}, "text": "200"}})
                with patch.object(service, "handle_document") as upload:
                    service.handle_update({"message": {"message_id": 45, "from": {"id": 100},
                        "chat": {"id": 100}, "document": {"file_id": "test"}}})
                    upload.assert_called_once_with(100, 45, 100, {"file_id": "test"})
                service.api.set_reaction.assert_not_called()
            finally:
                service.inline_executor.shutdown(wait=True)

    def test_reactions_are_best_effort_with_short_timeout_and_no_rate_limit_retry(self):
        api = bot.TelegramAPI("YOUR_API_TOKEN")
        session = MagicMock()
        api.local.session = session
        for emoji in ("👀", "🤔", None):
            response = MagicMock(status_code=200)
            response.json.return_value = {"ok": True, "result": True}
            session.post.return_value = response
            self.assertIsNone(api.set_reaction(200, 42, emoji))
            args, kwargs = session.post.call_args
            self.assertTrue(args[0].endswith("/setMessageReaction"))
            self.assertEqual(kwargs["timeout"], (0.5, 0.5))
            self.assertEqual(kwargs["data"]["chat_id"], 200)
            self.assertEqual(kwargs["data"]["message_id"], 42)
            self.assertEqual(json.loads(kwargs["data"]["reaction"]),
                             [{"type": "emoji", "emoji": emoji}] if emoji else [])
        for status in (400, 403, 429, 503, "timeout"):
            with self.subTest(status=status), patch.object(bot.time, "sleep") as sleep:
                session.reset_mock()
                response = MagicMock(status_code=status)
                response.json.return_value = {"ok": False, "parameters": {"retry_after": 1}}
                session.post.return_value = response
                session.post.side_effect = bot.requests.Timeout("test timeout") if status == "timeout" else None
                self.assertIsNone(api.set_reaction(200, 42, "👀"))
                session.post.assert_called_once()
                sleep.assert_not_called()

    def test_runtime_reload_waits_for_jobs_and_inline_then_applies_atomically(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            with patch.object(bot, "CONTROL_PATH", root / "control.json"), \
                 patch.object(bot, "CONTROL_RESULT_PATH", root / "result.json"):
                service = bot.Bot(MagicMock(), bot.ACLStore(root / "acl.json", 100))
                values = dict(bot.RELOAD_DEFAULTS, MAX_VIDEO_BYTES=2000000)
                request = {"id": "a" * 32, "action": "reload", "expires": bot.time.time() + 60,
                           "settings": values, "pid": os.getpid(), "instance": service.control_instance}
                bot.CONTROL_PATH.write_text(json.dumps(request), encoding="utf-8")
                service.jobs.put((1, 2, 3, "url"))
                before = bot.MAX_VIDEO_BYTES
                self.assertTrue(service.runtime_control_tick())
                self.assertEqual(bot.MAX_VIDEO_BYTES, before)
                service.jobs.get_nowait()
                service.jobs.task_done()
                service.inline_futures.add("busy")
                self.assertTrue(service.runtime_control_tick())
                service.inline_futures.clear()
                # Restore all globals even if deployment environment differs.
                with patch.dict(bot.__dict__, {key: bot.__dict__[key]
                                for key in bot.validate_runtime_settings(values)}):
                    self.assertFalse(service.runtime_control_tick())
                    self.assertEqual(bot.MAX_VIDEO_BYTES, 2000000)
                    self.assertTrue(json.loads(bot.CONTROL_RESULT_PATH.read_text())["ok"])
                    request["id"] = "b" * 32
                    request["settings"]["MAX_VIDEO_BYTES"] = 50000001
                    bot.CONTROL_PATH.write_text(json.dumps(request), encoding="utf-8")
                    self.assertFalse(service.runtime_control_tick())
                    self.assertEqual(bot.MAX_VIDEO_BYTES, 2000000)
                    self.assertFalse(json.loads(bot.CONTROL_RESULT_PATH.read_text())["ok"])
                service.inline_executor.shutdown(wait=True)

    def test_drain_can_resume_with_durable_jobs_pending_across_restart(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            with patch.object(bot, "CONTROL_PATH", root / "control.json"), \
                 patch.object(bot, "CONTROL_RESULT_PATH", root / "result.json"):
                path = root / "acl.json"
                store = bot.ACLStore(path, 100)
                store.add(200)
                job = (200, 42, 200, "https://x.com/test/status/123")
                self.assertTrue(store.consume(200, job=job)[0])
                service = bot.Bot(MagicMock(), store)
                request = {"id": "c" * 32, "action": "drain", "expires": bot.time.time() + 60,
                           "pid": os.getpid(), "instance": service.control_instance}
                bot.CONTROL_PATH.write_text(json.dumps(request), encoding="utf-8")
                self.assertTrue(service.runtime_control_tick())
                self.assertTrue(service.runtime_control_tick())
                self.assertFalse(service.stop_event.is_set())
                self.assertFalse(bot.CONTROL_RESULT_PATH.exists())
                request.update(id="d" * 32, action="resume")
                bot.CONTROL_PATH.write_text(json.dumps(request), encoding="utf-8")
                self.assertFalse(service.runtime_control_tick())
                self.assertTrue(json.loads(bot.CONTROL_RESULT_PATH.read_text())["ok"])
                service.stop()
                # Restart ignores old control requests, but restores queued work.
                restored = bot.ACLStore(path, 100)
                replacement = bot.Bot(MagicMock(), restored)
                self.assertFalse(replacement.runtime_control_tick())
                self.assertFalse(restored.consume(200, job=job)[0])
                replacement.process_url = MagicMock()
                replacement.worker.start()
                try:
                    deadline = bot.time.monotonic() + 3
                    while replacement.jobs.unfinished_tasks and bot.time.monotonic() < deadline:
                        bot.time.sleep(0.01)
                    self.assertEqual(replacement.jobs.unfinished_tasks, 0)
                    replacement.process_url.assert_called_once_with(*job)
                    saved = bot.ACLStore(path, 100)
                    self.assertEqual(saved.data["users"]["200"]["usage_count"], 1)
                    self.assertFalse(saved.data["pending_jobs"])
                finally:
                    replacement.stop()
                    replacement.worker.join(3)
                    service.inline_executor.shutdown(wait=True)
                    replacement.inline_executor.shutdown(wait=True)

    def test_reload_ack_failure_preserves_applied_result_without_pausing_intake(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            values = dict(bot.RELOAD_DEFAULTS, MAX_VIDEO_BYTES=2000000)
            with patch.object(bot, "CONTROL_PATH", root / "control.json"), \
                 patch.object(bot, "CONTROL_RESULT_PATH", root / "result.json"), \
                 patch.dict(bot.__dict__, {key: bot.__dict__[key]
                            for key in bot.validate_runtime_settings(values)}):
                service = bot.Bot(MagicMock(), bot.ACLStore(root / "acl.json", 100))
                request = {"id": "f" * 32, "action": "reload", "expires": 1060,
                           "settings": values, "pid": os.getpid(), "instance": service.control_instance}
                bot.CONTROL_PATH.write_text(json.dumps(request), encoding="utf-8")
                try:
                    with patch.object(bot.time, "time", return_value=1000), \
                         patch.object(bot.time, "monotonic", return_value=1000), \
                         patch.object(bot, "atomic_write_text", side_effect=OSError("disk full")):
                        self.assertFalse(service.runtime_control_tick())
                    self.assertEqual(bot.MAX_VIDEO_BYTES, 2000000)
                    self.assertIsNone(service.control_pending)
                    self.assertFalse(bot.CONTROL_RESULT_PATH.exists())
                    # A late acknowledgement must not reapply or relabel a completed reload.
                    with patch.object(bot.time, "time", return_value=2000), \
                         patch.object(bot.time, "monotonic", return_value=2000), \
                         patch.object(bot, "validate_runtime_settings", side_effect=AssertionError("reapplied")):
                        self.assertFalse(service.runtime_control_tick())
                    result = json.loads(bot.CONTROL_RESULT_PATH.read_text())
                    self.assertEqual(result["id"], request["id"])
                    self.assertTrue(result["ok"])
                finally:
                    service.inline_executor.shutdown(wait=True)

    def test_drain_ack_failure_cannot_extend_handoff_pause(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            with patch.object(bot, "CONTROL_PATH", root / "control.json"), \
                 patch.object(bot, "CONTROL_RESULT_PATH", root / "result.json"):
                service = bot.Bot(MagicMock(), bot.ACLStore(root / "acl.json", 100))
                service.inline_futures.add("busy")
                bot.CONTROL_PATH.write_text(json.dumps({"id": "1" * 32, "action": "drain",
                    "expires": 1060, "pid": os.getpid(), "instance": service.control_instance}), encoding="utf-8")
                try:
                    with patch.object(bot.time, "time", return_value=1000), \
                         patch.object(bot.time, "monotonic", return_value=1000):
                        self.assertTrue(service.runtime_control_tick())
                    service.inline_futures.clear()
                    with patch.object(bot.time, "time", return_value=1059), \
                         patch.object(bot.time, "monotonic", return_value=1059), \
                         patch.object(bot, "atomic_write_text", side_effect=OSError("disk full")):
                        self.assertTrue(service.runtime_control_tick())
                    # Finishing near the request deadline still gets a separate handoff window.
                    with patch.object(bot.time, "time", return_value=1061), \
                         patch.object(bot.time, "monotonic", return_value=1061), \
                         patch.object(bot, "atomic_write_text", side_effect=OSError("disk full")):
                        self.assertTrue(service.runtime_control_tick())
                    with patch.object(bot.time, "time", return_value=1180), \
                         patch.object(bot.time, "monotonic", return_value=1180), \
                         patch.object(bot, "atomic_write_text", side_effect=OSError("disk full")):
                        self.assertFalse(service.runtime_control_tick())
                    self.assertIsNone(service.control_pending)
                finally:
                    service.inline_futures.clear()
                    service.inline_executor.shutdown(wait=True)

    def test_runtime_control_wait_timeout_uses_monotonic_clock(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            with patch.object(bot, "CONTROL_PATH", root / "control.json"), \
                 patch.object(bot, "CONTROL_RESULT_PATH", root / "result.json"):
                service = bot.Bot(MagicMock(), bot.ACLStore(root / "acl.json", 100))
                service.inline_futures.add("busy")
                bot.CONTROL_PATH.write_text(json.dumps({"id": "2" * 32, "action": "drain",
                    "expires": 1060, "pid": os.getpid(), "instance": service.control_instance}), encoding="utf-8")
                try:
                    with patch.object(bot.time, "time", return_value=1000), \
                         patch.object(bot.time, "monotonic", return_value=1000):
                        self.assertTrue(service.runtime_control_tick())
                    with patch.object(bot.time, "time", return_value=10000), \
                         patch.object(bot.time, "monotonic", return_value=1001):
                        self.assertTrue(service.runtime_control_tick())
                    with patch.object(bot.time, "time", return_value=0), \
                         patch.object(bot.time, "monotonic", return_value=1061):
                        self.assertFalse(service.runtime_control_tick())
                    self.assertFalse(json.loads(bot.CONTROL_RESULT_PATH.read_text())["ok"])
                finally:
                    service.inline_futures.clear()
                    service.inline_executor.shutdown(wait=True)

    def test_runtime_control_cli_releases_publish_lock_and_detects_replacement(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            locks = {}
            def open_lock(path, mode):
                name = Path(path).name
                lock = (root / name).open(mode)
                locks[name] = lock
                return lock
            def replace_request(_seconds):
                self.assertTrue(locks["x-tweet-bot-control.lock"].closed)
                self.assertFalse(locks["x-tweet-bot-deploy.lock"].closed)
                request = json.loads((root / "control.json").read_text())
                request["id"] = "3" * 32
                request["action"] = "resume"
                (root / "control.json").write_text(json.dumps(request), encoding="utf-8")
            with patch.dict(sys.modules, {"fcntl": MagicMock()}), \
                 patch.object(config_cli, "open", side_effect=open_lock, create=True), \
                 patch.object(config_cli, "CONTROL_PATH", root / "control.json"), \
                 patch.object(config_cli, "CONTROL_RESULT_PATH", root / "result.json"), \
                 patch.object(config_cli, "service_identity", return_value=(123, "a" * 32)), \
                 patch.object(config_cli.shutil, "chown"), \
                 patch.object(config_cli.time, "sleep", side_effect=replace_request) as waiting:
                with self.assertRaisesRegex(SystemExit, "[Ss]uperseded") as error:
                    config_cli.runtime_control("drain", {})
                self.assertNotIn("unchanged", str(error.exception))
                self.assertEqual(waiting.call_count, 1)

    def test_runtime_control_accepts_current_request_written_before_bot_initializes(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            instance = "a" * 32
            request = {"id": "b" * 32, "action": "drain", "expires": bot.time.time() + 60,
                       "pid": os.getpid(), "instance": instance}
            (root / "control.json").write_text(json.dumps(request), encoding="utf-8")
            with patch.object(bot, "CONTROL_PATH", root / "control.json"), \
                 patch.object(bot, "CONTROL_RESULT_PATH", root / "result.json"), \
                 patch.dict(os.environ, {"INVOCATION_ID": instance}):
                service = bot.Bot(MagicMock(), bot.ACLStore(root / "acl.json", 100))
                try:
                    self.assertTrue(service.runtime_control_tick())
                    result = json.loads(bot.CONTROL_RESULT_PATH.read_text())
                    self.assertTrue(result["ok"])
                    for key in ("id", "pid", "instance"):
                        self.assertEqual(result[key], request[key])
                finally:
                    service.inline_executor.shutdown(wait=True)

    def test_runtime_control_ignores_requests_for_another_process_or_invocation(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            with patch.object(bot, "CONTROL_PATH", root / "control.json"), \
                 patch.object(bot, "CONTROL_RESULT_PATH", root / "result.json"), \
                 patch.dict(os.environ, {"INVOCATION_ID": "a" * 32}):
                service = bot.Bot(MagicMock(), bot.ACLStore(root / "acl.json", 100))
                try:
                    for pid, instance in ((os.getpid() + 1, service.control_instance), (os.getpid(), "b" * 32)):
                        with self.subTest(pid=pid, instance=instance):
                            bot.CONTROL_PATH.write_text(json.dumps({"id": "c" * 32,
                                "action": "drain", "expires": bot.time.time() + 60,
                                "pid": pid, "instance": instance}), encoding="utf-8")
                            self.assertFalse(service.runtime_control_tick())
                            self.assertIsNone(service.control_pending)
                            self.assertFalse(bot.CONTROL_RESULT_PATH.exists())
                    service.inline_futures.add("busy")
                    request = {"id": "d" * 32, "action": "drain", "expires": bot.time.time() + 60,
                               "pid": os.getpid(), "instance": service.control_instance}
                    bot.CONTROL_PATH.write_text(json.dumps(request), encoding="utf-8")
                    self.assertTrue(service.runtime_control_tick())
                    pending = service.control_pending
                    request.update(id="e" * 32, action="resume", instance="b" * 32)
                    bot.CONTROL_PATH.write_text(json.dumps(request), encoding="utf-8")
                    self.assertTrue(service.runtime_control_tick())
                    self.assertIs(service.control_pending, pending)
                    self.assertFalse(bot.CONTROL_RESULT_PATH.exists())
                finally:
                    service.inline_futures.clear()
                    service.inline_executor.shutdown(wait=True)

    def test_runtime_control_cli_rechecks_instance_before_accepting_acknowledgement(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            def open_lock(path, mode):
                return (root / Path(path).name).open(mode)
            def publish(path, text):
                path.write_text(text, encoding="utf-8")
                if acknowledged:
                    result = json.loads(text)
                    result.update(ok=True, handoff_deadline=1000)
                    (root / "result.json").write_text(json.dumps(result), encoding="utf-8")
            for replacement, acknowledged in ((identity, ack) for identity in
                    ((124, "a" * 32), (123, "b" * 32)) for ack in (True, False)):
                with self.subTest(replacement=replacement, acknowledged=acknowledged), \
                     patch.dict(sys.modules, {"fcntl": MagicMock()}), \
                     patch.object(config_cli, "open", side_effect=open_lock, create=True), \
                     patch.object(config_cli, "CONTROL_PATH", root / "control.json"), \
                     patch.object(config_cli, "CONTROL_RESULT_PATH", root / "result.json"), \
                     patch.object(config_cli, "atomic_write_text", side_effect=publish), \
                     patch.object(config_cli, "service_identity", side_effect=[(123, "a" * 32), replacement]), \
                     patch.object(config_cli.time, "monotonic", side_effect=range(100)), \
                     patch.object(config_cli.time, "sleep"), \
                     patch.object(config_cli.shutil, "chown"), patch("builtins.print") as output:
                    with self.assertRaisesRegex(SystemExit, "[Rr]estart|[Cc]hang|[Rr]eplac"):
                        config_cli.runtime_control("drain", {})
                    output.assert_not_called()

    def test_runtime_control_service_identity_requires_running_pid_and_invocation(self):
        for state, pid, instance in (("active", "123", "a" * 32), ("inactive", "0", ""),
                                    ("activating", "123", "a" * 32), ("active", "0", "a" * 32),
                                    ("active", "123", "invalid"), ("deactivating", "123", "a" * 32)):
            with self.subTest(state=state, pid=pid, instance=instance), \
                 patch.object(config_cli.subprocess, "check_output",
                    return_value=f"MainPID={pid}\nInvocationID={instance}\nActiveState={state}\n") as query:
                if state in {"active", "activating"} and pid == "123" and instance == "a" * 32:
                    self.assertEqual(config_cli.service_identity(), (123, instance))
                else:
                    with self.assertRaises(SystemExit):
                        config_cli.service_identity()
                self.assertEqual(query.call_count, 1)

    @unittest.skipUnless(sys.platform.startswith("linux"), "requires Linux flock and inherited file descriptors")
    def test_runtime_control_real_locks_allow_resume_and_inherited_deployment_fd(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            child = """import builtins, json, sys, time
from pathlib import Path
from unittest.mock import patch
import bot
import config_cli
root, mode = Path(sys.argv[1]), sys.argv[2]
write = config_cli.atomic_write_text
def open_lock(path, mode):
    return builtins.open(root / Path(path).name, mode)
def publish(path, text):
    write(path, text)
    result = json.loads(text)
    if result['action'] == 'resume':
        result.update(ok=True)
        write(root / 'result.json', json.dumps(result))
with patch.object(config_cli, 'open', side_effect=open_lock, create=True), \\
     patch.object(config_cli, 'CONTROL_PATH', root / 'control.json'), \\
     patch.object(config_cli, 'CONTROL_RESULT_PATH', root / 'result.json'), \\
     patch.object(config_cli, 'atomic_write_text', side_effect=publish), \\
     patch.object(config_cli, 'service_identity', return_value=(123, 'a' * 32)), \\
     patch.object(config_cli.shutil, 'chown'):
    if mode == 'wait':
        try:
            config_cli.runtime_control('drain', {})
        except SystemExit as error:
            assert 'superseded' in str(error), str(error)
        else:
            raise AssertionError('drain was not cancelled')
    else:
        if mode == 'deployment':
            try:
                config_cli.runtime_control('resume', {})
            except SystemExit as error:
                assert 'Deployment is running' in str(error), str(error)
            else:
                raise AssertionError('exclusive deployment lock was ignored')
        config_cli.runtime_control('resume', {}, deployment=mode == 'deployment')
"""
            command = [sys.executable, "-c", child, str(root)]
            waiting = subprocess.Popen(command + ["wait"], cwd=Path(__file__).parent,
                                       stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
            try:
                deadline = bot.time.monotonic() + 5
                while not (root / "control.json").exists() and bot.time.monotonic() < deadline:
                    if waiting.poll() is not None:
                        break
                    bot.time.sleep(0.02)
                self.assertTrue((root / "control.json").exists())
                result = subprocess.run(command + ["resume"], cwd=Path(__file__).parent,
                                        capture_output=True, text=True, timeout=5)
                self.assertEqual(result.returncode, 0, result.stderr)
                stdout, stderr = waiting.communicate(timeout=5)
                self.assertEqual(waiting.returncode, 0, stdout + stderr)
            finally:
                if waiting.poll() is None:
                    waiting.kill()
                    waiting.communicate()
            result = subprocess.run(["bash", "-c", 'exec 9> "$1"; flock -n 9; shift; exec "$@"', "test",
                str(root / "x-tweet-bot-deploy.lock"), *command, "deployment"],
                cwd=Path(__file__).parent, capture_output=True, text=True, timeout=5)
            self.assertEqual(result.returncode, 0, result.stderr)

    def test_runtime_settings_validate_defaults_and_reject_secrets_or_invalid_values(self):
        self.assertIsInstance(bot.validate_runtime_settings(bot.RELOAD_DEFAULTS), dict)
        for extra in ({"BOT_TOKEN": "not-a-token"}, {"MAX_QUEUE": True},
                      {"BOT_TIMEZONE": "../invalid"}, {"OWNER_CONTACT_URL": "javascript:bad"}):
            with self.assertRaises(ValueError):
                bot.validate_runtime_settings(dict(bot.RELOAD_DEFAULTS, **extra))

    def test_drain_allows_running_worker_to_finish_before_acknowledging(self):
        import threading
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            with patch.object(bot, "CONTROL_PATH", root / "control.json"), \
                 patch.object(bot, "CONTROL_RESULT_PATH", root / "result.json"):
                store = bot.ACLStore(root / "acl.json", 100)
                store.add(200)
                job = (200, 42, 200, "https://x.com/test/status/123")
                self.assertTrue(store.consume(200, job=job)[0])
                service = bot.Bot(MagicMock(), store)
                entered, release = threading.Event(), threading.Event()
                def process(*_args):
                    entered.set()
                    release.wait(5)
                service.process_url = process
                service.worker.start()
                try:
                    self.assertTrue(entered.wait(2))
                    bot.CONTROL_PATH.write_text(json.dumps({"id": "e" * 32,
                        "action": "drain", "expires": bot.time.time() + 60,
                        "pid": os.getpid(), "instance": service.control_instance}), encoding="utf-8")
                    self.assertTrue(service.runtime_control_tick())
                    self.assertFalse(bot.CONTROL_RESULT_PATH.exists())
                    release.set()
                    service.jobs.join()
                    self.assertTrue(service.runtime_control_tick())
                    result = json.loads(bot.CONTROL_RESULT_PATH.read_text())
                    self.assertTrue(result["ok"])
                    self.assertGreater(result["handoff_deadline"], bot.time.monotonic() + 110)
                    self.assertFalse(store.data["pending_jobs"])
                    self.assertEqual(store.data["users"]["200"]["usage_count"], 1)
                    self.assertTrue(service.worker.is_alive())
                finally:
                    release.set()
                    service.stop()
                    service.worker.join(6)
                    service.inline_executor.shutdown(wait=True)

    def test_video_fallback_never_accepts_audio_or_interrupted_candidates(self):
        self.assertEqual(Path(video_downloader.__file__).parent, Path(bot.__file__).parent)
        import yt_dlp
        from video_downloader import YoutubeDL, VideoTooLarge
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            formats = [{"format_id": name, "url": f"https://example.com/{name}.mp4", "ext": "mp4",
                        "vcodec": codec, "acodec": "aac"} for name, codec in (("audio", "none"), ("video", "h264"))]
            with YoutubeDL({"quiet": True, "outtmpl": str(root / "%(id)s.%(ext)s")}) as downloader, \
                 patch.object(yt_dlp.YoutubeDL, "process_info", side_effect=VideoTooLarge()) as attempt:
                with self.assertRaises(yt_dlp.utils.DownloadError):
                    downloader.process_info({"id": "test", "title": "test", "formats": formats, **formats[-1]})
                self.assertEqual(attempt.call_count, 1)
                self.assertFalse(downloader.params["skip_unavailable_fragments"])
            hidden = root / ".video-interrupted"
            hidden.mkdir()
            for filename in ("unfinished.mp4", "unfinished.mp4.part-Frag1", "unfinished.temp.mp4"):
                (hidden / filename).write_bytes(b"partial")
            complete = root / "complete.mp4"
            complete.write_bytes(b"complete")
            self.assertEqual(bot.media_files(root), [complete])

    @unittest.skipUnless(shutil.which("ffmpeg") and shutil.which("ffprobe"), "FFmpeg is required")
    def test_ffmpeg_stream_limit_retries_without_accepting_truncated_video(self):
        import functools
        import threading
        from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
        from video_downloader import YoutubeDL
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            for name, source in (("high", "testsrc2=size=320x240:rate=24"), ("low", "color=size=128x72:rate=24")):
                subprocess.run(["ffmpeg", "-v", "error", "-f", "lavfi", "-i", source, "-t", "5",
                                "-c:v", "mpeg2video", "-f", "mpegts", str(root / f"{name}.ts")], check=True, timeout=30)
                (root / f"{name}.m3u8").write_text(
                    f"#EXTM3U\n#EXT-X-TARGETDURATION:5\n#EXTINF:5,\n{name}.ts\n#EXT-X-ENDLIST\n", encoding="utf-8")
            class Handler(SimpleHTTPRequestHandler):
                def log_message(self, *args):
                    pass
            with ThreadingHTTPServer(("127.0.0.1", 0), functools.partial(Handler, directory=folder)) as server:
                worker = threading.Thread(target=server.serve_forever, daemon=True)
                worker.start()
                try:
                    formats = [{"format_id": name, "url": f"http://127.0.0.1:{server.server_port}/{name}.m3u8",
                                "ext": "mp4", "height": height, "vcodec": "mpeg2video", "acodec": "none",
                                "protocol": "m3u8"} for name, height in (("low", 72), ("high", 240))]
                    progress = []
                    with YoutubeDL({"quiet": True, "noprogress": True, "proxy": "", "max_filesize": 100000,
                                    "external_downloader": {"default": "ffmpeg"},
                                    "outtmpl": str(root / "output" / "%(id)s.%(ext)s"),
                                    "progress_hooks": [lambda item: progress.append(item.get("downloaded_bytes", 0))]}) as downloader:
                        info = {"id": "test", "title": "test", "formats": formats, **formats[-1]}
                        downloader.process_info(info)
                    self.assertEqual(info["height"], 72)
                    self.assertGreater(max(progress), 100000)
                    self.assertLess(max(progress), 150000)
                    output = root / "output" / "test.mp4"
                    self.assertLessEqual(output.stat().st_size, 100000)
                    duration = float(subprocess.check_output(["ffprobe", "-v", "error", "-show_entries", "format=duration",
                                     "-of", "default=noprint_wrappers=1:nokey=1", str(output)], text=True, timeout=10))
                    self.assertGreaterEqual(duration, 4.9)
                    self.assertFalse(list((root / "output").glob(".video-*")))
                finally:
                    server.shutdown()
                    worker.join(timeout=5)

    def test_unknown_video_size_retries_cleanly_and_preserves_completed_media(self):
        import threading
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
        from video_downloader import YoutubeDL
        from yt_dlp.utils import DownloadError

        limit = int(os.environ.get("TEST_VIDEO_FALLBACK_LIMIT", "131072"))
        requests_seen = []
        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_GET(self):
                requests_seen.append(self.path)
                self.send_response(200)
                self.send_header("Content-Type", "video/mp4")
                self.end_headers()  # Deliberately omit Content-Length.
                try:
                    remaining = limit * 3 if self.path == "/high" else 1024
                    while remaining:
                        block = b"H" * min(65536, remaining) if self.path == "/high" else b"L" * remaining
                        self.wfile.write(block)
                        remaining -= len(block)
                except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
                    pass

        with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
            worker = threading.Thread(target=server.serve_forever, daemon=True)
            worker.start()
            try:
                with tempfile.TemporaryDirectory() as folder:
                    root = Path(folder)
                    (root / "photo.jpg").write_bytes(b"original photo")
                    formats = [{"format_id": name, "url": f"http://127.0.0.1:{server.server_port}/{name}",
                                "ext": "mp4", "height": height, "vcodec": "h264", "acodec": "aac",
                                "protocol": "http"} for name, height in (("low", 720), ("high", 1080))]
                    progress = []
                    with YoutubeDL({"quiet": True, "noprogress": True, "max_filesize": limit,
                                    "proxy": "", "outtmpl": str(root / "%(id)s.%(ext)s"),
                                    "progress_hooks": [lambda item: progress.append(item.get("downloaded_bytes", 0))]}) as downloader:
                        info = {"id": "video", "title": "video", "extractor": "test", "formats": formats, **formats[-1]}
                        downloader.process_info(info)
                        self.assertEqual(info["height"], 720)
                        self.assertEqual((root / "video.mp4").read_bytes(), b"L" * 1024)
                        self.assertEqual(requests_seen, ["/high", "/low"])
                        self.assertGreater(max(progress), limit)
                        self.assertLessEqual(max(progress), limit + 65536)
                        self.assertFalse(list(root.glob(".video-*")))
                        self.assertEqual((root / "photo.jpg").read_bytes(), b"original photo")
                        info = {**info, "id": "oversized", "formats": [formats[-1]]}
                        with self.assertRaises(DownloadError):
                            downloader.process_info(info)
                        self.assertFalse((root / "oversized.mp4").exists())
                        self.assertFalse(list(root.glob(".video-*")))
            finally:
                server.shutdown()
                worker.join(timeout=5)

    def test_photo_urls_request_original_without_changing_other_hosts(self):
        for source, expected in (
            ("https://pbs.twimg.com/media/image.jpg", "https://pbs.twimg.com/media/image.jpg?name=orig"),
            ("https://pbs.twimg.com/media/image.png:large", "https://pbs.twimg.com/media/image.png?name=orig"),
            ("https://pbs.twimg.com/media/image?format=png&name=small", "https://pbs.twimg.com/media/image?format=png&name=orig"),
            ("https://pbs.twimg.com/media/image.jpg?name=orig", "https://pbs.twimg.com/media/image.jpg?name=orig"),
            ("https://pbs.twimg.com/profile_images/avatar.jpg", "https://pbs.twimg.com/profile_images/avatar.jpg"),
            ("https://example.com/media/image.jpg", None),
        ):
            with self.subTest(source=source):
                self.assertEqual(bot.original_photo_url(source), expected)

    def test_video_selectors_keep_best_unknown_size_and_respect_custom_limit(self):
        from yt_dlp import YoutubeDL
        limit = 20_000_000
        with tempfile.TemporaryDirectory() as temporary, patch.object(bot, "MAX_VIDEO_BYTES", limit), \
             patch.object(bot, "media_files", return_value=[]), \
             patch.object(bot, "run_command", return_value=MagicMock(stdout="", returncode=0)) as runner:
            bot.download_media("https://x.com/example/status/123", Path(temporary), allow_cookies=False)
        gallery, video = [call.args[0] for call in runner.call_args_list]
        selector = video[video.index("--format") + 1]
        self.assertIn("downloader.ytdl.format=" + selector, gallery)
        self.assertIn(f"downloader.ytdl.filesize-max={limit}", gallery)
        self.assertNotIn("--filesize-max", gallery)
        self.assertIn(f"downloader.http.filesize-max={max(bot.MAX_MEDIA_BYTES, limit)}", gallery)
        self.assertIn(f"downloader.ytdl.module={Path(bot.__file__).with_name('video_downloader.py')}", gallery)
        self.assertEqual(video[:2], [sys.executable, str(Path(bot.__file__).with_name("video_downloader.py"))])
        self.assertIn("extractor.twitter.size=orig", gallery)
        self.assertEqual(video[video.index("--max-filesize") + 1], str(limit))
        formats = [{"format_id": str(h), "url": f"https://example.com/{h}.mp4", "ext": "mp4",
                    "height": h, "vcodec": "h264", "acodec": "aac"} for h in (270, 720, 1080)]
        with YoutubeDL({"quiet": True}) as downloader:
            select = downloader.build_format_selector(selector)
            def chosen():
                return [f["height"] for f in select({"formats": formats, "has_merged_format": True, "incomplete_formats": False})]
            self.assertEqual(chosen(), [1080])
            formats[-1]["filesize_approx"] = limit * 10
            self.assertEqual(chosen(), [1080])
            formats[-1]["filesize"] = limit + 1
            self.assertEqual(chosen(), [720])
            formats[1]["filesize"] = limit
            self.assertEqual(chosen(), [720])
            for fmt in formats:
                fmt["filesize"] = limit + 1
            self.assertEqual(chosen(), [])

    def test_report_defaults_to_midnight_and_preserves_explicit_hour(self):
        root = Path(__file__).parent
        env = dict(os.environ, BOT_TIMEZONE="UTC", DAILY_RESET_HOUR="0")
        for value, expected in ((None, 0), ("22", 22)):
            with self.subTest(value=value):
                env.pop("DAILY_REPORT_HOUR", None)
                if value is not None:
                    env["DAILY_REPORT_HOUR"] = value
                output = subprocess.check_output(
                    [sys.executable, "-c", "import bot; print(bot.DAILY_REPORT_HOUR)"],
                    cwd=root, env=env, text=True, timeout=30,
                )
                self.assertEqual(int(output.strip()), expected)
        self.assertIn("DAILY_REPORT_HOUR=0\n", (root / "deploy.sh").read_text(encoding="utf-8"))
        self.assertEqual(bot.APP_VERSION, (root / "VERSION").read_text().strip())

    def test_empty_media_is_rejected_without_losing_valid_file(self):
        with tempfile.TemporaryDirectory() as directory:
            empty, valid = Path(directory) / "empty.mp4", Path(directory) / "valid.mp4"
            empty.touch()
            valid.write_bytes(b"valid")
            self.assertEqual(bot.trim_files([empty, valid]), ([valid], [("empty.mp4", "media_skipped")]))
            response = MagicMock()
            response.__enter__.return_value = response
            response.headers = {}
            response.raw.read1.return_value = b""
            with patch.object(bot, "fxtwitter_media", return_value=[{"type": "video", "url": "https://video.twimg.com/a.mp4"}]), \
                 patch.object(bot, "trusted_twimg_response", return_value=response):
                self.assertEqual(bot.download_fxtwitter_media({}, Path(directory)), ([], 0))
            self.assertFalse((Path(directory) / "fxtwitter_1.mp4").exists())

    def test_parallel_downloads_preserve_order_and_shared_budget(self):
        import threading
        import time
        for limit in (100, 5):
            with self.subTest(limit=limit), tempfile.TemporaryDirectory() as directory:
                lock = threading.Lock()
                barrier = threading.Barrier(2)
                active = peak = 0
                def response_for(url, **kwargs):
                    index = int(Path(url).stem)
                    response = MagicMock()
                    response.headers = {}
                    def enter():
                        nonlocal active, peak
                        with lock:
                            active += 1
                            peak = max(peak, active)
                        barrier.wait(timeout=3)
                        return response
                    def leave(*args):
                        nonlocal active
                        with lock:
                            active -= 1
                    response.__enter__.side_effect = enter
                    response.__exit__.side_effect = leave
                    chunks = iter([bytes([index]) * 4, b""])
                    def read(*args, **kwargs):
                        if index == 1:
                            time.sleep(0.02)
                        return next(chunks, b"")
                    response.raw.read1.side_effect = read
                    return response
                media = [{"type": "photo", "url": f"https://pbs.twimg.com/{i}.jpg"} for i in (1, 2)]
                with patch.object(bot, "fxtwitter_media", return_value=media), \
                     patch.object(bot, "trusted_twimg_response", side_effect=response_for), \
                     patch.object(bot, "MAX_TOTAL_BYTES", limit):
                    files, oversized = bot.download_fxtwitter_media({}, Path(directory))
                self.assertEqual(peak, 2)
                self.assertEqual(oversized, 0)
                self.assertLessEqual(sum(p.stat().st_size for p in files), limit)
                self.assertEqual(files, sorted(files))
                if limit == 100:
                    self.assertEqual([p.read_bytes() for p in files], [b"\x01" * 4, b"\x02" * 4])
                else:
                    self.assertEqual(len(files), 1)

    def test_known_empty_text_skips_oembed(self):
        with tempfile.TemporaryDirectory() as directory:
            media = Path(directory) / "source.mp4"
            media.write_bytes(b"source")
            api = MagicMock()
            service = bot.Bot(api, bot.ACLStore(Path(directory) / "acl.json", 100))
            tweet = {"text": "", "author": {"name": "Example", "screen_name": "example"},
                     "media": {"all": [{"type": "gif", "url": "https://video.twimg.com/a.mp4"}]}}
            with patch.object(bot, "TMP_DIR", Path(directory)), patch.object(bot, "fetch_fxtwitter", return_value=tweet), \
                 patch.object(bot, "download_fxtwitter_media", return_value=([media], 0)), \
                 patch.object(bot, "fetch_tweet_text") as fallback:
                service.process_url(100, 1, 100, "https://x.com/example/status/123")
            fallback.assert_not_called()
            self.assertIn("Example", api.send_previews.call_args.args[2])
            api.send_documents.assert_not_called()

    def test_parallel_deadline_keeps_completed_file_and_removes_partial(self):
        import threading
        barrier = threading.Barrier(2)
        complete = threading.Event()
        clock = MagicMock(return_value=0)
        def response_for(url, **kwargs):
            first = url.endswith("/1.jpg")
            response = MagicMock()
            response.headers = {}
            def enter():
                barrier.wait(timeout=3)
                return response
            response.__enter__.side_effect = enter
            response.__exit__.side_effect = lambda *args: complete.set() if first else None
            chunks = iter([b"complete", b""])
            def read(*args, **kwargs):
                if first:
                    return next(chunks, b"")
                if not complete.wait(timeout=3):
                    raise AssertionError("first download did not finish")
                clock.return_value = 241
                return b"partial"
            response.raw.read1.side_effect = read
            return response
        with tempfile.TemporaryDirectory() as directory:
            media = [{"type": "photo", "url": f"https://pbs.twimg.com/{i}.jpg"} for i in (1, 2)]
            with patch.object(bot, "fxtwitter_media", return_value=media), \
                 patch.object(bot, "trusted_twimg_response", side_effect=response_for), \
                 patch.object(bot.time, "monotonic", clock):
                files, _ = bot.download_fxtwitter_media({}, Path(directory))
            self.assertEqual(files, [Path(directory) / "fxtwitter_1.jpg"])
            self.assertEqual(files[0].read_bytes(), b"complete")
            self.assertEqual(list(Path(directory).iterdir()), files)

    def test_chat_action_does_not_retry_rate_limit(self):
        api = bot.TelegramAPI("YOUR_API_TOKEN")
        response = MagicMock(status_code=429)
        response.json.return_value = {"ok": False, "parameters": {"retry_after": 30}}
        session = MagicMock()
        session.post.return_value = response
        api.local.session = session
        with patch.object(bot.time, "sleep") as sleep:
            api.send_action(100, "upload_document")
        sleep.assert_not_called()
        session.post.assert_called_once()
        self.assertEqual(session.post.call_args.kwargs["timeout"], (2, 3))

    def test_streaming_upload_does_not_preload_or_retry_timeout(self):
        api = bot.TelegramAPI("YOUR_API_TOKEN")
        with tempfile.TemporaryFile() as stream:
            stream.write(b"x" * 1024 * 1024)
            stream.seek(0)
            def post(url, data, **kwargs):
                self.assertEqual(stream.tell(), 0)
                self.assertIsInstance(data, bot.MultipartEncoder)
                self.assertGreater(data.len, 1024 * 1024)
                self.assertLessEqual(len(data.read(8192)), 8192)
                self.assertLess(stream.tell(), 1024 * 1024)
                raise bot.requests.Timeout("simulated")
            session = MagicMock()
            session.post.side_effect = post
            api.local.session = session
            with self.assertRaises(RuntimeError):
                api.call("sendDocument", {"chat_id": 100}, {"document": ("test.mp4", stream)})
            session.post.assert_called_once()

    def test_gif_preview_and_document_share_bytes_and_mixed_previews_keep_order(self):
        with tempfile.TemporaryDirectory() as directory:
            photo, animation = Path(directory) / "photo.jpg", Path(directory) / "animation.gif"
            photo.write_bytes(b"photo")
            animation.write_bytes(b"GIF89a-test")
            api = bot.TelegramAPI("YOUR_API_TOKEN")
            calls = []
            def capture(method, data, files, **kwargs):
                calls.append((method, data, [(name, handle.read()) for name, handle in files.values()]))
                return {"message_id": len(calls)}
            api.call = capture
            result = api.send_previews(100, [animation], "caption", tweet_id="123")
            api.send_documents(100, [animation], tweet_id="123")
            self.assertEqual(len(result), 1)
            self.assertEqual([call[0] for call in calls], ["sendAnimation", "sendDocument"])
            self.assertEqual(calls[0][2], calls[1][2])
            self.assertEqual(calls[0][2][0][0], "X_123_01.gif")
            calls.clear()
            result = api.send_previews(100, [photo, animation], "<b>caption</b>", parse_mode="HTML", tweet_id="123")
            self.assertEqual(len(result), 2)
            self.assertEqual([call[0] for call in calls], ["sendPhoto", "sendAnimation"])
            self.assertEqual([call[1]["caption"] for call in calls], ["<b>caption</b>", ""])
            self.assertEqual(calls[1][2][0][0], "X_123_02.gif")

    def test_gif_posts_keep_source_mp4_for_preview_without_document(self):
        tweet = {"id": "123", "text": "mixed", "author": {"name": "Example", "screen_name": "example"},
                 "media": {"all": [{"type": kind, "url": f"https://video.twimg.com/{i}.mp4"}
                                    for i, kind in enumerate(("gif", "video"))]}}
        with tempfile.TemporaryDirectory() as directory:
            animation, video = Path(directory) / "fxtwitter_1.mp4", Path(directory) / "fxtwitter_2.mp4"
            for path in (animation, video):
                path.write_bytes(b"media")
            store = bot.ACLStore(Path(directory) / "acl.json", 100)
            api = MagicMock()
            service = bot.Bot(api, store)
            for files in ([animation, video], [animation]):
                api.reset_mock()
                with self.subTest(files=files), patch.object(bot, "TMP_DIR", Path(directory)), \
                     patch.object(bot, "fetch_fxtwitter", return_value=tweet), \
                     patch.object(bot, "download_fxtwitter_media", return_value=(files, 0)), \
                     patch.object(bot, "run_command") as command, \
                     patch.object(bot, "download_media", return_value=([], "", False)):
                    service.process_url(100, 10, 100, "https://x.com/example/status/123")
                command.assert_not_called()
                self.assertEqual(api.send_previews.call_args.args[1], files)
                api.send_documents.assert_not_called()
                self.assertFalse(list(Path(directory).glob("*.gif")))

    def test_deploy_keeps_config_health_check_inside_rollback_protection(self):
        script = (Path(__file__).parent / "deploy.sh").read_text(encoding="utf-8")
        health_check = script.index("/usr/local/sbin/x-tweet-bot-config status")
        rollback_commit = script.index("trap - EXIT ERR INT TERM")
        self.assertLess(health_check, rollback_commit)
        bash = shutil.which("bash") or str(Path(os.environ.get("ProgramFiles", "")) / "Git/bin/bash.exe")
        if Path(bash).exists():
            checks = "config_status=" + script.split("\nconfig_status=", 1)[1].split("trap - EXIT ERR INT TERM\n", 1)[0]
            checks = checks.replace("/usr/local/sbin/x-tweet-bot-config status", "config_status")
            harness = """set -e
SERVICE=test.service
systemctl() { if [[ $1 == show ]]; then printf '123\\n'; fi; }
config_status() { return 1; }
rollback_deploy() { printf 'rolled_back\\n'; exit 1; }
trap rollback_deploy ERR
""" + checks + "printf 'incorrectly_committed\\n'\n"
            result = subprocess.run([bash, "-c", harness], capture_output=True, text=True, timeout=15)
            self.assertEqual((result.returncode, result.stdout.strip()), (1, "rolled_back"), result.stderr)

    def test_deploy_cleanup_failure_or_termination_preserves_the_live_environment(self):
        bash = shutil.which("bash") or str(Path(os.environ.get("ProgramFiles", "")) / "Git/bin/bash.exe")
        if not Path(bash).exists():
            self.skipTest("Bash is required")
        script = (Path(__file__).parent / "deploy.sh").read_text(encoding="utf-8")
        cleanup = "cleanup_candidate() {\n" + script.split("cleanup_candidate() {\n", 1)[1].split(
            "\ntrap cleanup_candidate EXIT", 1)[0]
        committed = script.split("# Health checks passed: the candidate is now the live environment.\n", 1)[1].split(
            '\necho "service=', 1)[0]
        harness = """set -u
INSTALL_DIR="$PWD/install"
candidate_venv="$INSTALL_DIR/.venv-candidate.live"
previous_venv_target="$INSTALL_DIR/.venv-candidate.old"
rollback_dir="$INSTALL_DIR/.deploy-rollback.test"
swapped_venv=true
draining=false
mode=$1
mkdir -p "$candidate_venv" "$previous_venv_target" "$rollback_dir"
printf 'live\\n' > "$candidate_venv/marker"
ln -s "$candidate_venv" "$INSTALL_DIR/venv"
[[ -L "$INSTALL_DIR/venv" ]] || exit 77
""" + cleanup + """
(
  set -e
  trap cleanup_candidate EXIT
  rm() {
    if [[ ${@: -1} == "$rollback_dir" ]]; then
      if [[ $mode == term ]]; then kill -TERM "$BASHPID"; fi
      return 1
    fi
    command rm "$@"
  }
""" + committed + """
)
result=$?
if [[ $mode == term ]]; then [[ $result == 143 ]] || exit 1
else [[ $result == 0 ]] || exit 1; fi
[[ -L "$INSTALL_DIR/venv" && -f "$INSTALL_DIR/venv/marker" ]] || exit 1
printf 'preserved\\n'
"""
        for mode in ("failure", "term"):
            with tempfile.TemporaryDirectory() as folder:
                result = subprocess.run([bash, "-c", harness, "test", mode], cwd=folder,
                                        capture_output=True, text=True, timeout=15)
            if result.returncode == 77:
                self.skipTest("POSIX symlinks are required")
            with self.subTest(mode=mode):
                self.assertEqual((result.returncode, result.stdout.strip()), (0, "preserved"), result.stderr)
                if mode == "failure":
                    self.assertIn("Warning: could not remove old deployment files", result.stderr)

    def test_deploy_rollback_preserves_old_venv_before_and_after_swap(self):
        bash = shutil.which("bash") or str(Path(os.environ.get("ProgramFiles", "")) / "Git/bin/bash.exe")
        if not Path(bash).exists():
            self.skipTest("Bash is required")
        script = (Path(__file__).parent / "deploy.sh").read_text(encoding="utf-8")
        rollback = "rollback_deploy() {\n" + script.split("rollback_deploy() {\n", 1)[1].split(
            "\nif systemctl is-active", 1)[0]
        harness = """set -e
INSTALL_DIR="$PWD/install"
rollback_dir="$INSTALL_DIR/.deploy-rollback.test"
candidate_venv="$INSTALL_DIR/candidate"
old_venv="$INSTALL_DIR/old"
SERVICE=test.service
swapped_venv=true
deploy_targets=()
systemctl() { return 0; }
mkdir -p "$rollback_dir" "$candidate_venv" "$old_venv"
if [[ $1 == swapped ]]; then
  ln -s "$old_venv" "$rollback_dir/venv"
  ln -s "$candidate_venv" "$INSTALL_DIR/venv"
else
  ln -s "$old_venv" "$INSTALL_DIR/venv"
fi
[[ -L "$INSTALL_DIR/venv" ]] || exit 77
""" + rollback + """
set +e
(rollback_deploy 23)
result=$?
set -e
[[ $result == 23 ]]
[[ -L "$INSTALL_DIR/venv" ]]
[[ $(readlink "$INSTALL_DIR/venv") == "$old_venv" ]]
printf 'restored\\n'
"""
        for phase in ("before_move", "swapped"):
            with tempfile.TemporaryDirectory() as folder:
                result = subprocess.run([bash, "-c", harness, "test", phase], cwd=folder,
                                        capture_output=True, text=True, timeout=15)
            if result.returncode == 77:
                self.skipTest("POSIX symlinks are required")
            with self.subTest(phase=phase):
                self.assertEqual((result.returncode, result.stdout.strip()), (0, "restored"), result.stderr)

    def test_access_restore_rejects_transitional_or_unverifiable_service_state(self):
        blocked = [(state, pid, 0) for state, pid in (
            ("active", "123"), ("activating", "123"), ("deactivating", "123"),
            ("reloading", "123"), ("activating", "0"), ("inactive", "123"),
            ("failed", "123"), ("", ""), ("unknown", "0"),
        )] + [("inactive", "0", 1)]
        for state, pid, returncode in blocked:
            with self.subTest(state=state, pid=pid, returncode=returncode), \
                 patch.object(config_cli.os, "geteuid", return_value=0, create=True), \
                 patch.object(config_cli.sys, "argv", ["config", "import-access"]), \
                 patch.object(config_cli.sys, "stdin", io.StringIO('{"version":1,"users":[]}')), \
                 patch.object(config_cli, "load_env", return_value={}), \
                 patch.object(config_cli, "acl_store") as store, patch("builtins.print"):
                def query(arguments, **kwargs):
                    code = (0 if state == "active" else 3) if "is-active" in arguments else returncode
                    return subprocess.CompletedProcess(arguments, code, stdout=f"ActiveState={state}\nMainPID={pid}\n")
                with patch.object(config_cli.subprocess, "run", side_effect=query), \
                     self.assertRaises(SystemExit):
                    config_cli.main()
                store.assert_not_called()
        for error in (OSError(), subprocess.TimeoutExpired("systemctl", 5)):
            with self.subTest(error=type(error).__name__), \
                 patch.object(config_cli.os, "geteuid", return_value=0, create=True), \
                 patch.object(config_cli.sys, "argv", ["config", "import-access"]), \
                 patch.object(config_cli, "load_env", return_value={}), \
                 patch.object(config_cli, "acl_store") as store, \
                 patch.object(config_cli.subprocess, "run", side_effect=error), self.assertRaises(SystemExit):
                config_cli.main()
            store.assert_not_called()

    def test_access_restore_accepts_only_confirmed_stopped_service(self):
        snapshot = {"version": 1, "users": []}
        for state in ("inactive", "failed"):
            with self.subTest(state=state), patch.object(config_cli.os, "geteuid", return_value=0, create=True), \
                 patch.object(config_cli.sys, "argv", ["config", "import-access"]), \
                 patch.object(config_cli.sys, "stdin", io.StringIO(json.dumps(snapshot))), \
                 patch.object(config_cli, "load_env", return_value={}), \
                 patch.object(config_cli, "acl_store") as store, patch("builtins.print"):
                store.return_value.import_access.return_value = 0
                with patch.object(config_cli.subprocess, "run", return_value=subprocess.CompletedProcess(
                    [], 0, stdout=f"ActiveState={state}\nMainPID=0\n")):
                    self.assertEqual(config_cli.main(), 0)
                store.return_value.import_access.assert_called_once_with(snapshot)

    def test_inline_photos_obey_result_limit_and_skip_unneeded_video_lookup(self):
        photos = [{"type": "photo", "url": f"https://pbs.twimg.com/media/example{index}.jpg"}
                  for index in range(bot.INLINE_RESULT_LIMIT + 1)]
        video = {"type": "video", "url": "https://video.twimg.com/example.mp4",
                 "thumbnail_url": "https://pbs.twimg.com/media/thumbnail.jpg"}
        for media in (photos, photos[:bot.INLINE_RESULT_LIMIT] + [video]):
            with self.subTest(media_count=len(media)), patch.object(bot, "fetch_fxtwitter", return_value={
                "id": "123", "text": "example", "media": {"all": media},
            }), patch.object(bot, "remote_media_size", return_value=100) as size:
                results = bot.build_inline_results("https://x.com/example/status/123")
                self.assertEqual(len(results), bot.INLINE_RESULT_LIMIT)
                self.assertTrue(all(result["type"] == "photo" for result in results))
                size.assert_not_called()

    def test_post_ids_and_metadata_profiles_are_safe_for_original_filenames(self):
        for value in ("９９", "1" * 26, "123\r\nHeader"):
            with self.subTest(value=value):
                self.assertIsNone(bot.fxtwitter_tweet_url({"id": value}))
        for value in ("９９", "1" * 26):
            self.assertIsNone(bot.normalize_status_url(f"https://x.com/example/status/{value}"))
        self.assertEqual(bot.fxtwitter_tweet_url({"id": "123", "author": {"screen_name": "invalid/name"}}),
                         "https://x.com/i/status/123")
        self.assertEqual(bot.fxtwitter_tweet_url({"id": "123", "author": {"screen_name": "@example"}}),
                         "https://x.com/example/status/123")

    def test_cli_rejects_malformed_user_and_owner_state_without_writing(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "acl.json"
            for state in ([], True, {"owner_id": True}, {"users": []}, {"users": None}, {"users": [1]},
                          {"users": {"100": []}}, {"users": {"100": {"quota": True}}}, {"pending_applications": [1]}):
                with self.subTest(state=state):
                    path.write_text(json.dumps(state), encoding="utf-8")
                    before = path.read_bytes()
                    with patch.object(config_cli.os, "geteuid", return_value=0, create=True), \
                         patch.object(config_cli.sys, "argv", ["config", "status"]), \
                         patch.object(config_cli, "load_env", return_value={}), \
                         patch.object(config_cli, "STATE_PATH", path), patch("builtins.print") as output:
                        self.assertEqual(config_cli.main(), 1)
                        output.assert_any_call("state=invalid")
                    self.assertEqual(path.read_bytes(), before)
            for state in ([], {"owner_id": True}, {"owner_id": "100"}, {"owner_id": -1}):
                path.write_text(json.dumps(state), encoding="utf-8")
                before = path.read_bytes()
                with self.assertRaisesRegex(SystemExit, "Could not validate"):
                    config_cli.validate_owner_assignment(path, 100)
                self.assertEqual(path.read_bytes(), before)

    def test_traffic_window_keeps_only_24_hours_and_bounded_private_state(self):
        with tempfile.TemporaryDirectory() as directory, patch.object(bot.time, "time") as clock, \
             patch.object(bot, "service_traffic") as counters, patch.object(bot, "atomic_write_text") as save:
            clock.return_value = 0
            window = bot.TrafficWindow(Path(directory) / "traffic.json")
            for minute in range(1501):
                clock.return_value = minute * 60
                counters.return_value = (100 + minute * 10, 200 + minute * 20)
                window.sample()
            self.assertEqual(window.totals(), (14400, 28800, 86400))
            self.assertEqual(len(window.samples), 1440)
            self.assertLess(len(save.call_args.args[1]), 128 * 1024)
            self.assertNotIn("users", save.call_args.args[1])
            clock.return_value += 121
            self.assertEqual(window.totals(), (None, None, 0))

    def test_traffic_history_survives_restart_without_counting_the_previous_run_twice(self):
        with tempfile.TemporaryDirectory() as directory, patch.object(bot.time, "time") as clock, \
             patch.object(bot, "service_traffic") as counters:
            path = Path(directory) / "traffic.json"
            clock.return_value, counters.return_value = 1000, (100, 200)
            window = bot.TrafficWindow(path)
            window.run_id = "first"
            window.sample()
            clock.return_value, counters.return_value = 1060, (130, 240)
            window.sample()
            clock.return_value, counters.return_value = 1080, (5, 10)
            restarted = bot.TrafficWindow(path)
            restarted.run_id = "second"
            restarted.sample()
            self.assertEqual(restarted.totals(), (30, 40, 80))
            clock.return_value, counters.return_value = 1140, (20, 35)
            restarted.sample()
            self.assertEqual(restarted.totals(), (45, 65, 140))
            self.assertEqual(list(path.parent.glob("*.tmp")), [])
            if os.name != "nt":
                self.assertEqual(path.stat().st_mode & 0o777, 0o600)

    def test_traffic_history_preserves_recent_data_after_extended_downtime(self):
        with tempfile.TemporaryDirectory() as directory, patch.object(bot.time, "time") as clock, \
             patch.object(bot, "service_traffic") as counters:
            path = Path(directory) / "traffic.json"
            clock.return_value, counters.return_value = 1000, (100, 200)
            window = bot.TrafficWindow(path)
            window.run_id = "first"
            window.sample()
            clock.return_value, counters.return_value = 1060, (130, 240)
            window.sample()
            clock.return_value, counters.return_value = 4600, (5, 10)
            restarted = bot.TrafficWindow(path)
            restarted.run_id = "second"
            restarted.sample()
            self.assertEqual(restarted.totals(), (30, 40, 3600))

    def test_traffic_window_restarts_partial_coverage_after_gaps_or_counter_resets(self):
        for now, counters_value in ((1200, (200, 300)), (900, (200, 300)), (1070, (1, 2))):
            with self.subTest(now=now), tempfile.TemporaryDirectory() as directory, \
                 patch.object(bot.time, "time") as clock, patch.object(bot, "service_traffic") as counters:
                clock.return_value, counters.return_value = 1000, (100, 200)
                window = bot.TrafficWindow(Path(directory) / "traffic.json")
                window.sample()
                clock.return_value, counters.return_value = 1060, (130, 240)
                window.sample()
                clock.return_value, counters.return_value = now, counters_value
                window.sample()
                self.assertEqual(window.totals(), (0, 0, 0))

    def test_unavailable_traffic_and_failed_persistence_do_not_break_bot_or_invent_usage(self):
        with tempfile.TemporaryDirectory() as directory, patch.object(bot.time, "time") as clock, \
             patch.object(bot, "service_traffic") as counters:
            clock.return_value, counters.return_value = 1000, (100, 200)
            window = bot.TrafficWindow(Path(directory) / "traffic.json")
            window.sample()
            clock.return_value, counters.return_value = 1060, (None, None)
            window.sample()
            self.assertEqual(window.totals(), (None, None, 0))
            clock.return_value, counters.return_value = 1120, (130, 240)
            with patch.object(bot, "atomic_write_text", side_effect=OSError), self.assertLogs(bot.LOG, level="WARNING"):
                window.sample()
            self.assertEqual(window.totals(), (30, 40, 120))

    def test_traffic_window_rejects_invalid_history_without_touching_user_data(self):
        valid = {"version": 1, "run": "test", "last": [1000, 100, 200], "since": 900,
                 "samples": [[16, 10, 20]]}
        bad_states = ("invalid", "[]", "x" * (128 * 1024 + 1), *(
            json.dumps({**valid, **changes}) for changes in (
                {"version": True}, {"since": False}, {"last": [1000, -1, 10]},
                {"last": [1000, 10, True]}, {"samples": [[16, 10, 20]] * 1441},
                {"samples": [[17, 10, 20]]}, {"samples": [[16, 10, 20], [16, 0, 0]]},
                {"samples": [[16, 1 << 64, 0]]}, {"run": []}, {"since": 1001},
            )
        ))
        with tempfile.TemporaryDirectory() as directory, patch.object(bot.time, "time", return_value=1000):
            path = Path(directory) / "traffic.json"
            acl = Path(directory) / "acl.json"
            acl.write_text("preserved", encoding="utf-8")
            for content in bad_states:
                with self.subTest(content=content[:80]), self.assertLogs(bot.LOG, level="WARNING"):
                    path.write_text(content, encoding="utf-8")
                    window = bot.TrafficWindow(path)
                self.assertEqual(window.samples, [])
                self.assertEqual(window.totals(), (None, None, 0))
            self.assertEqual(acl.read_text(encoding="utf-8"), "preserved")

    def test_traffic_recorder_samples_independently_until_stopped(self):
        with tempfile.TemporaryDirectory() as directory:
            window = bot.TrafficWindow(Path(directory) / "traffic.json")
            stop = MagicMock()
            stop.wait.side_effect = [False, False, True]
            with patch.object(window, "sample") as sample:
                window.record(stop)
            self.assertEqual(sample.call_count, 2)
            self.assertEqual([call.args for call in stop.wait.call_args_list], [(60,), (60,), (60,)])

    def test_original_media_names_use_post_id_and_preserve_bytes_for_single_and_grouped_files(self):
        with tempfile.TemporaryDirectory() as directory:
            first, second = Path(directory) / "fxtwitter_3.JPG", Path(directory) / "downloader.MP4"
            first.write_bytes(b"original one")
            second.write_bytes(b"original two")
            api = bot.TelegramAPI("YOUR_API_TOKEN")
            uploads = []
            def capture(method, data, files, **kwargs):
                if method == "sendDocument":
                    self.assertEqual(data["disable_content_type_detection"], "true")
                else:
                    self.assertTrue(all(item["disable_content_type_detection"] for item in json.loads(data["media"])))
                uploads.append((method, [(name, handle.read()) for name, handle in files.values()]))
            api.call = capture
            api.send_documents(100, [first], tweet_id="123456789")
            api.send_documents(100, [first, second], tweet_id="123456789")
            self.assertEqual(uploads, [
                ("sendDocument", [("X_123456789_01.jpg", b"original one")]),
                ("sendMediaGroup", [("X_123456789_01.jpg", b"original one"), ("X_123456789_02.mp4", b"original two")]),
            ])
            self.assertEqual(first.read_bytes(), b"original one")
            self.assertEqual(second.read_bytes(), b"original two")
            for invalid_id in ("../secret", "1\r\nHeader", "９９", "1" * 26):
                with self.assertRaises(ValueError):
                    api.send_documents(100, [first], tweet_id=invalid_id)

    def test_video_upload_names_cover_single_and_mixed_media_without_changing_bytes(self):
        with tempfile.TemporaryDirectory() as directory, patch.object(bot, "video_dimensions", return_value=(640, 360)):
            photo = Path(directory) / "download.JPG"
            video = Path(directory) / "download.MP4"
            photo.write_bytes(b"photo")
            video.write_bytes(b"video")
            api = bot.TelegramAPI("YOUR_API_TOKEN")
            uploads = []
            def capture(method, data, files, **kwargs):
                uploads.append((method, data, [(name, handle.read()) for name, handle in files.values()]))
            api.call = capture
            api.send_previews(100, [video], "caption", tweet_id="123")
            api.send_previews(100, [photo, video], "caption", tweet_id="123")
            self.assertEqual(uploads[0][0], "sendVideo")
            self.assertEqual(uploads[0][2], [("X_123_01.mp4", b"video")])
            self.assertEqual((uploads[0][1]["width"], uploads[0][1]["height"]), (640, 360))
            self.assertEqual(uploads[1][0], "sendMediaGroup")
            self.assertEqual(uploads[1][2], [("X_123_01.jpg", b"photo"), ("X_123_02.mp4", b"video")])
            media = json.loads(uploads[1][1]["media"])
            self.assertTrue(media[1]["supports_streaming"])
            self.assertEqual(video.read_bytes(), b"video")
            for invalid_id in ("../secret", "1\r\nHeader", "９９", "1" * 26):
                with self.assertRaises(ValueError):
                    api.send_previews(100, [video], "caption", tweet_id=invalid_id)

    def test_keyboard_json_preserves_unpadded_menus_in_four_languages(self):
        for language in bot.PUBLIC_TEXT:
            with self.subTest(language=language), bot.language_scope(language):
                original = bot.user_menu_keyboard(True)
                before = json.dumps(original)
                rows = json.loads(bot.keyboard_json(original))["inline_keyboard"]
                self.assertEqual([len(row) for row in rows], [2, 2, 2])
                self.assertEqual(rows, original["inline_keyboard"])
                for row in rows:
                    for button in row:
                        self.assertEqual(button["text"], button["text"].strip())
                        self.assertNotIn("\u2002", button["text"])
                self.assertEqual(rows[-1][-1]["text"], f'↩️ {bot.admin_text("back")}')
                self.assertEqual(json.dumps(original), before)
                self.assertNotIn("nav:usercontrols", str(bot.user_menu_keyboard(False)))
                for keyboard in (bot.owner_keyboard(), bot.start_keyboard(language, False, True), bot.cookie_menu_keyboard()):
                    self.assertEqual(json.loads(bot.keyboard_json(keyboard)), keyboard)
                api = bot.TelegramAPI("YOUR_API_TOKEN")
                api.call = MagicMock()
                api.send_message(100, "menu", reply_markup=original)
                self.assertEqual(api.call.call_args.args[1]["reply_markup"], bot.keyboard_json(original))
                api.edit_message(100, 1, "menu", reply_markup=original)
                self.assertEqual(api.call.call_args.args[1]["reply_markup"], bot.keyboard_json(original))

    def test_owner_assignment_clears_only_the_owners_pending_application(self):
        for assignment in ("claim", "environment"):
            with self.subTest(assignment=assignment), tempfile.TemporaryDirectory() as directory:
                path = Path(directory) / "acl.json"
                store = bot.ACLStore(path)
                store.request_access(100, now=1)
                store.request_access(200, now=2)
                store.set_language(100, "ja")
                with patch.object(bot, "BOOTSTRAP_CODE", "YOUR_CLAIM_CODE"):
                    if assignment == "claim":
                        self.assertTrue(store.claim(100, "YOUR_CLAIM_CODE"))
                    else:
                        store = bot.ACLStore(path, 100)
                self.assertEqual(store.owner_id, 100)
                self.assertEqual([row["user_id"] for row in store.pending()], [200])
                self.assertEqual(store.language(100), "ja")
                self.assertEqual(bot.ACLStore(path).pending(), store.pending())

    def test_help_has_feedback_and_back_without_credit_in_every_language(self):
        with patch.object(bot, "OWNER_CONTACT_URL", "https://example.com/contact"):
            for language in bot.PUBLIC_TEXT:
                text = bot.public_help_text(language)
                self.assertEqual(text, bot.public_text(language, "help_allowed") + "\n\n" + bot.public_text(language, "recent_updates"))
                self.assertNotIn("Powered by", text)
                self.assertEqual(bot.public_help_keyboard(language)["inline_keyboard"][-1:], [
                    [{"text": bot.public_text(language, "feedback"), "url": "https://example.com/contact"},
                     {"text": bot.public_text(language, "back"), "callback_data": "public:main"}],
                ])

    def test_cookie_download_rejects_malformed_file_metadata_before_http(self):
        api = bot.TelegramAPI("YOUR_API_TOKEN")
        for metadata in (None, [], ["invalid"], "invalid", {},
                         {"file_path": None}, {"file_path": []}, {"file_path": 123}):
            with self.subTest(metadata=metadata), patch.object(api, "call", return_value=metadata), \
                 patch.object(api, "session") as session:
                with self.assertRaises(RuntimeError):
                    api.download_file("example", bot.MAX_COOKIE_BYTES)
                session.assert_not_called()

    def test_oembed_preserves_literal_entities_spaces_and_link_punctuation(self):
        cases = (
            ("<p>&amp;lt;b&amp;gt; &amp;amp; &#x1F642;</p>", "&lt;b&gt; &amp; 🙂"),
            ("<p>Hello <a>world</a>!<br>  indented</p>", "Hello world!\n  indented"),
            ("<p>left  right &amp; center</p>", "left  right & center"),
        )
        for markup, expected in cases:
            response = MagicMock()
            response.json.return_value = {"html": markup}
            with self.subTest(markup=markup), patch.object(bot, "http_session") as session:
                session.return_value.get.return_value = response
                self.assertEqual(bot.fetch_tweet_text("https://x.com/example/status/123")[0], expected)

    def test_corrupt_cookie_alert_state_does_not_suppress_notifications(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "cookie-alert.json"
            for payload in ([], None, "invalid", {"last_sent": float("nan")},
                            {"last_sent": float("inf")}, {"last_sent": -1}, {"last_sent": 10 ** 400}):
                with self.subTest(payload=payload):
                    path.write_text(json.dumps(payload), encoding="utf-8")
                    self.assertTrue(bot.cookie_alert_due(path, now=100_000))

    def test_unavailable_post_does_not_log_raw_extractor_output(self):
        marker = "PRIVATE_COOKIE_VALUE"
        with tempfile.TemporaryDirectory() as directory, patch.object(bot, "TMP_DIR", Path(directory)), \
             patch.object(bot, "fetch_fxtwitter", return_value=None) as fetch, \
             patch.object(bot, "fetch_tweet_text", return_value=("", "", "")), \
             patch.object(bot, "download_media", return_value=([], "", False)):
            store = bot.ACLStore(Path(directory) / "acl.json", 100)
            service = bot.Bot(MagicMock(), store)
            with self.assertLogs(bot.LOG, level="WARNING") as logs:
                service.process_url(100, 1, 100, "https://x.com/example/status/123")
            fetch.assert_called_once()  # no second round of post sources after extraction
            self.assertNotIn(marker, " ".join(logs.output))
            self.assertEqual(service.api.send_message.call_args.args[1], bot.public_text("zh", "post_unavailable"))
            service.inline_executor.shutdown(wait=True)

    def test_unknown_cookie_import_errors_do_not_expose_raw_details(self):
        marker = "PRIVATE_COOKIE_VALUE"
        for language in bot.PUBLIC_TEXT:
            with self.subTest(language=language), tempfile.TemporaryDirectory() as directory, bot.language_scope(language):
                store = bot.ACLStore(Path(directory) / "acl.json", 100)
                service = bot.Bot(MagicMock(), store)
                service.pending_cookie_uploads.add(100)
                service.api.download_file.side_effect = RuntimeError(marker)
                with self.assertLogs(bot.LOG, level="WARNING") as logs:
                    service.handle_document(100, 1, 100, {"file_id": "example", "file_size": 4})
                self.assertNotIn(marker, " ".join(logs.output))
                message = service.api.send_message.call_args.args[1]
                self.assertNotIn(marker, message)
                self.assertEqual(message, bot.admin_text("cookie_import_failed").format(reason=bot.admin_text("cookie_invalid")))
                self.assertIn(100, service.pending_cookie_uploads)
                service.inline_executor.shutdown(wait=True)

    def test_telegram_malformed_responses_fail_safely_without_leaking_payloads(self):
        cases = [
            (502, None), (502, []), (200, "YOUR_API_TOKEN"),
            (429, {"ok": False, "parameters": ["invalid"]}),
            (429, {"ok": False, "parameters": {"retry_after": float("inf")}}),
            (200, {"ok": False, "error_code": [400]}),
            (200, {"ok": False, "error_code": "bad"}),
        ]
        api = bot.TelegramAPI("YOUR_API_TOKEN")
        for status, payload in cases:
            with self.subTest(status=status, payload=payload):
                response = MagicMock(status_code=status)
                response.json.return_value = payload
                session = MagicMock(post=MagicMock(return_value=response))
                with patch.object(api, "session", return_value=session), patch.object(bot.time, "sleep") as sleep:
                    with self.assertRaises(RuntimeError) as error:
                        api.call("getUpdates")
                    self.assertNotIn("YOUR_API_TOKEN", str(error.exception))
                    sleep.assert_not_called()
                    session.post.assert_called_once()
        response = MagicMock(status_code=200)
        response.json.side_effect = ValueError("YOUR_API_TOKEN")
        with patch.object(api, "session", return_value=MagicMock(post=MagicMock(return_value=response))):
            with self.assertRaisesRegex(RuntimeError, "invalid JSON") as error:
                api.call("getUpdates")
            self.assertTrue(error.exception.__suppress_context__)
            self.assertNotIn("YOUR_API_TOKEN", str(error.exception))

    def test_telegram_validates_entire_update_batch_before_acknowledgement(self):
        api = bot.TelegramAPI("YOUR_API_TOKEN")
        invalid = [None, {}, 1, [None], [{}], [{"update_id": "1"}],
                   [{"update_id": True}], [{"update_id": -1}],
                   [{"update_id": 1}, {"update_id": []}]]
        response = MagicMock(status_code=200)
        with patch.object(api, "session", return_value=MagicMock(post=MagicMock(return_value=response))):
            for result in invalid:
                with self.subTest(result=result), self.assertRaisesRegex(RuntimeError, "invalid updates"):
                    response.json.return_value = {"ok": True, "result": result}
                    api.call("getUpdates")
            for result in ([], [{"update_id": 0}], [{"update_id": 123}]):
                response.json.return_value = {"ok": True, "result": result}
                self.assertEqual(api.call("getUpdates"), result)

    def test_polling_retries_malformed_json_without_acknowledging_or_exiting(self):
        for payload in (None, [], {"ok": True, "result": [None]}):
            with self.subTest(payload=payload), tempfile.TemporaryDirectory() as directory:
                store = bot.ACLStore(Path(directory) / "acl.json", 100)
                api = bot.TelegramAPI("YOUR_API_TOKEN")
                response = MagicMock(status_code=200)
                response.json.return_value = payload
                api.local.session = MagicMock(post=MagicMock(return_value=response))
                service = bot.Bot(api, store)
                service.workers = []
                with patch.object(api, "configure_commands"), patch.object(api, "configure_profile"), \
                     patch.object(service.traffic, "sample"), \
                     patch.object(bot, "cleanup_stale_media"), patch.object(bot, "load_update_offset", return_value=0), \
                     patch.object(bot, "save_update_offset") as save, \
                     patch.object(bot.time, "sleep", side_effect=lambda _: service.stop()) as sleep, \
                     self.assertLogs(bot.LOG, level="ERROR"):
                    service.start()
                    sleep.assert_called_once_with(5)
                    save.assert_not_called()
                service.inline_executor.shutdown(wait=True)

    def test_malformed_media_collections_preserve_inline_text_fallback(self):
        for media in ({"all": 1}, {"all": {}}, {"all": [None, {"type": ["photo"]}]},
                      {"all": [{"type": "photo", "url": ["invalid"]}]}):
            with self.subTest(media=media), patch.object(bot, "fetch_fxtwitter", return_value={
                "id": "123", "text": "example", "media": media,
            }):
                results = bot.build_inline_results("https://x.com/example/status/123")
                self.assertEqual(results[0]["type"], "article")
                self.assertIn("example", results[0]["input_message_content"]["message_text"])

    def test_invalid_optional_media_metadata_does_not_abort_inline_or_formats(self):
        item = {"type": "video", "url": "https://video.twimg.com/example.mp4",
                "thumbnail_url": "https://pbs.twimg.com/example.jpg",
                "width": "bad", "height": [], "duration": float("inf"),
                "formats": [{"container": "mp4", "url": "https://video.twimg.com/example.mp4",
                             "width": "bad", "height": {}, "bitrate": float("nan")} ]}
        tweet = {"id": "123", "text": "example", "media": {"all": [item]}}
        self.assertEqual(len(bot.sorted_mp4_formats(item)), 1)
        for formats in (1, {}, "invalid"):
            self.assertEqual(bot.sorted_mp4_formats({"formats": formats}), [])
        with patch.object(bot, "fetch_fxtwitter", return_value=tweet), \
             patch.object(bot, "remote_media_size", return_value=1):
            result = bot.build_inline_results("https://x.com/example/status/123")[0]
            self.assertEqual(result["type"], "video")
            for key in ("video_width", "video_height", "video_duration"):
                self.assertNotIn(key, result)
        self.assertEqual(item["width"], "bad")
        self.assertIsNone(bot.trusted_twimg_url("https://[invalid"))
        self.assertIsNone(bot.trusted_twimg_url(["https://pbs.twimg.com/example.jpg"]))

    def test_malformed_nested_media_still_reaches_normal_downloader(self):
        cases = [{"all": 1}, {"all": [{"type": ["video"]}]}, {"all": [{
            "type": "video", "url": "https://video.twimg.com/example.mp4",
            "formats": [{"container": "mp4", "url": "https://video.twimg.com/example.mp4", "width": "bad"}],
        }]}]
        for media in cases:
            with self.subTest(media=media), tempfile.TemporaryDirectory() as directory:
                store = bot.ACLStore(Path(directory) / "acl.json", 100)
                store.add(200)
                service = bot.Bot(MagicMock(), store)
                with patch.object(bot, "fetch_fxtwitter", return_value={"id": "123", "text": "example", "media": media}), \
                     patch.object(bot, "TMP_DIR", Path(directory)), \
                     patch.object(bot, "media_disk_available", return_value=True), \
                     patch.object(bot, "download_fxtwitter_media", return_value=([], 0)), \
                     patch.object(bot, "download_media", return_value=([], "", False)) as download:
                    service.process_url(200, 1, 200, "https://x.com/example/status/123")
                    download.assert_called_once()
                    messages = [call.args[1] for call in service.api.send_message.call_args_list]
                    self.assertIn("example", messages[0])
                    if bot.fxtwitter_media({"media": media}):
                        self.assertEqual(messages[1:], [bot.public_text("zh", "media_skipped")])
                    else:
                        self.assertEqual(len(messages), 1)
                service.stop()
                service.inline_executor.shutdown(wait=True)

    def test_video_skip_notices_follow_final_recovery_and_actual_rejection_reason(self):
        cases = [
            # Source videos, fallback videos, fallback photos, expected notice.
            (1, [5], [], None),
            (2, [5], [], "media_skipped"),
            (1, [], [5], "video_limited"),
            (1, [11], [], "video_limited"),
        ]
        for language in bot.PUBLIC_TEXT:
            for sources, video_sizes, photo_sizes, notice in cases:
                with self.subTest(language=language, sources=sources, notice=notice), tempfile.TemporaryDirectory() as directory:
                    store = bot.ACLStore(Path(directory) / "acl.json", 100)
                    store.add(200)
                    store.set_language(200, language)
                    service = bot.Bot(MagicMock(), store)
                    files = []
                    for suffix, sizes in (("mp4", video_sizes), ("jpg", photo_sizes)):
                        for index, size in enumerate(sizes):
                            path = Path(directory) / f"{index}.{suffix}"
                            path.write_bytes(b"x" * size)
                            files.append(path)
                    tweet = {"id": "123", "text": "example", "media": {"all": [
                        {"type": "video", "url": f"https://video.twimg.com/{index}.mp4"}
                        for index in range(sources)
                    ]}}
                    with patch.object(bot, "fetch_fxtwitter", return_value=tweet), \
                         patch.object(bot, "TMP_DIR", Path(directory)), \
                         patch.object(bot, "media_disk_available", return_value=True), \
                         patch.object(bot, "prepare_image", side_effect=lambda path: path), \
                         patch.object(bot, "download_fxtwitter_media", return_value=([], sources)), \
                         patch.object(bot, "download_media", return_value=(files, "fallback", False)), \
                         patch.object(bot, "MAX_VIDEO_BYTES", 10):
                        service.process_url(200, 1, 200, "https://x.com/example/status/123")
                    messages = [call.args[1] for call in service.api.send_message.call_args_list]
                    self.assertEqual(messages[-1] if notice else messages, bot.public_text(language, notice, count=1) if notice else [])
                    if notice == "media_skipped":
                        self.assertFalse(any("50 MB" in message for message in messages))
                    service.stop()
                    service.inline_executor.shutdown(wait=True)

    def test_total_media_limit_does_not_claim_telegram_single_video_limit(self):
        for language in bot.PUBLIC_TEXT:
            with self.subTest(language=language), tempfile.TemporaryDirectory() as directory:
                store = bot.ACLStore(Path(directory) / "acl.json", 100)
                store.add(200)
                store.set_language(200, language)
                service = bot.Bot(MagicMock(), store)
                files = [Path(directory) / f"{index}.mp4" for index in range(2)]
                for path in files:
                    path.write_bytes(b"x" * 8)
                with patch.object(bot, "fetch_fxtwitter", return_value={"id": "123", "text": "example"}), \
                     patch.object(bot, "TMP_DIR", Path(directory)), \
                     patch.object(bot, "media_disk_available", return_value=True), \
                     patch.object(bot, "download_media", return_value=(files, "fallback", False)), \
                     patch.object(bot, "MAX_VIDEO_BYTES", 10), patch.object(bot, "MAX_TOTAL_BYTES", 12):
                    service.process_url(200, 1, 200, "https://x.com/example/status/123")
                service.api.send_previews.assert_called_once()
                self.assertEqual(service.api.send_previews.call_args.args[1], files[:1])
                service.api.send_message.assert_called_once_with(200, bot.public_text(language, "media_skipped"))
                service.stop()
                service.inline_executor.shutdown(wait=True)

    def test_deeply_invalid_acl_cannot_replace_a_good_backup(self):
        cases = [
            {"pending_jobs": []}, {"owner_id": True},
            {"users": {"200": {"quota": "50"}}},
            {"users": {"200": {"quota": True}}},
            {"users": {"200": {"usage_count": "1"}}},
            {"users": {"200": {"user_id": 201}}},
            {"users": {"0200": {"quota": 50}}},
            {"users": {"200": {"first_name": []}}},
            {"users": {"200": {"quota_updated_at": -1}}},
            {"pending_applications": {"200": []}},
            {"pending_applications": {"200": {"requested_at": float("nan")}}},
            {"pending_applications": {"200": {"requested_at": True}}},
        ]
        for changes in cases:
            with self.subTest(changes=changes), tempfile.TemporaryDirectory() as directory:
                path = Path(directory) / "acl.json"
                store = bot.ACLStore(path, 100)
                store.add(200)
                good = path.read_bytes()
                store.backup_path.write_bytes(good)
                bad = {**json.loads(good), **changes}
                path.write_text(json.dumps(bad), encoding="utf-8")
                with self.assertLogs(bot.LOG, level="ERROR"):
                    store._save()
                self.assertEqual(store.backup_path.read_bytes(), good)
                path.write_text(json.dumps(bad), encoding="utf-8")
                with self.assertLogs(bot.LOG, level="ERROR"):
                    recovered = bot.ACLStore(path, 100)
                self.assertEqual(recovered.quota(200), bot.DEFAULT_DAILY_LIMIT)
                self.assertEqual(recovered.backup_path.read_bytes(), good)

    def test_access_snapshot_requires_explicit_strict_fields_without_partial_changes(self):
        valid = {"user_id": 200, "quota": 50, "updated_at": 1}
        cases = [{key: value for key, value in valid.items() if key != missing}
                 for missing in valid]
        cases += [{**valid, field: value} for field, values in (
            ("user_id", (True, "200", 200.5)), ("quota", (True, "50", 50.5)),
            ("updated_at", (True, "1", 1.5)),
        ) for value in values]
        with tempfile.TemporaryDirectory() as directory:
            store = bot.ACLStore(Path(directory) / "acl.json", 100)
            before = store.path.read_bytes()
            for item in cases:
                with self.subTest(item=item), self.assertRaises(ValueError):
                    store.import_access({"version": 1, "default_daily_limit": 100,
                                         "users": [valid, item]})
                self.assertEqual(store.path.read_bytes(), before)
                self.assertFalse(store.has_user(200))
            for version in (True, 1.0, "1"):
                with self.assertRaises(ValueError):
                    store.import_access({"version": version, "users": [valid]})
            with self.assertRaises(ValueError):
                store.import_access({"version": 1, "users": [valid, valid]})
            self.assertEqual(store.import_access({"version": 1, "users": [{**valid, "quota": None}]}), 1)
            self.assertTrue(store.is_admin(200))

    def test_cookie_download_always_closes_and_masks_stream_errors(self):
        api = bot.TelegramAPI("YOUR_API_TOKEN")
        api.call = MagicMock(return_value={"file_path": "example.txt"})
        for chunks, status, expected in (([b"ok"], 200, None), ([b"oversized"], 200, ValueError),
                                         ([], 403, RuntimeError),
                                         (bot.requests.ConnectionError(api.file_base + "/example.txt"), 200, RuntimeError)):
            with self.subTest(status=status, chunks=chunks):
                response = MagicMock(status_code=status)
                response.__enter__.return_value = response
                if isinstance(chunks, Exception):
                    response.iter_content.side_effect = chunks
                else:
                    response.iter_content.return_value = iter(chunks)
                with patch.object(api, "session", return_value=MagicMock(get=MagicMock(return_value=response))):
                    if expected:
                        with self.assertRaises(expected) as error:
                            api.download_file("example", 2)
                        self.assertNotIn("YOUR_API_TOKEN", str(error.exception))
                    else:
                        self.assertEqual(api.download_file("example", 2), b"ok")
                response.__exit__.assert_called_once()
        with tempfile.TemporaryDirectory() as directory:
            store = bot.ACLStore(Path(directory) / "acl.json", 100)
            service = bot.Bot(api, store)
            service.pending_cookie_uploads.add(100)
            api.send_message = MagicMock()
            with patch.object(api, "session", return_value=MagicMock(get=MagicMock(return_value=response))), self.assertLogs(bot.LOG, level="WARNING") as logs:
                service.handle_document(100, 1, 100, {"file_id": "example", "file_size": 2})
            self.assertNotIn("YOUR_API_TOKEN", " ".join(logs.output))
            service.stop()
            service.inline_executor.shutdown(wait=True)

    def test_unexpected_external_json_uses_existing_fallback(self):
        for payload in (None, [], "unexpected", 1):
            with self.subTest(payload=payload):
                response = MagicMock()
                response.json.return_value = payload
                with patch.object(bot, "http_session", return_value=MagicMock(get=MagicMock(return_value=response))):
                    self.assertIsNone(bot.fetch_fxtwitter("https://x.com/example/status/123"))
                    self.assertEqual(bot.fetch_tweet_text("https://x.com/example/status/123"), ("", "", ""))

    def test_consolidated_advanced_toggles_preserve_roles_and_localized_notices(self):
        actions = (
            ("debugtoggle", "implementation", "advanced_owner_only", lambda store: store.debug_mode(100)),
            ("externaltoggle", "access_switch", "access_owner_only", lambda store: store.external_access_enabled),
            ("autoapprovetoggle", "auto_approve", "auto_owner_only", lambda store: store.auto_approve_enabled),
        )
        for language in bot.PUBLIC_TEXT:
            with tempfile.TemporaryDirectory() as directory:
                store = bot.ACLStore(Path(directory) / "acl.json", 100)
                store.add(200)
                store.set_quota(200, None)
                store.add(300)
                for actor in (100, 200, 300):
                    store.set_language(actor, language)
                service = bot.Bot(MagicMock(), store)
                for action, label, error, current in actions:
                    for actor in (200, 300, 100, 100):
                        with self.subTest(language=language, action=action, actor=actor):
                            before = current(store)
                            service.api.reset_mock()
                            service.handle_callback({
                                "id": "toggle", "data": action + ":0", "from": {"id": actor},
                                "message": {"message_id": 1, "chat": {"id": actor}},
                            })
                            with bot.language_scope(language):
                                if actor != 100:
                                    self.assertEqual(current(store), before)
                                    service.api.edit_message.assert_not_called()
                                    service.api.answer_callback.assert_called_with(
                                        "toggle", bot.admin_text(error if actor == 200 else "admin_only"), alert=True,
                                    )
                                else:
                                    self.assertEqual(current(store), not before)
                                    states = ("open", "paused") if action == "externaltoggle" else ("on", "off")
                                    state = bot.admin_text(states[0] if current(store) else states[1])
                                    notice = f"{bot.admin_text(label)}已{state}。" if language == "zh" else f"{bot.admin_text(label)}: {state}"
                                    service.api.answer_callback.assert_called_with("toggle", notice)
                                    expected_keyboard = (bot.advanced_status_keyboard(store.debug_mode(100))
                                                         if action == "debugtoggle" else
                                                         bot.user_controls_keyboard(store.external_access_enabled, store.auto_approve_enabled))
                                    self.assertEqual(service.api.edit_message.call_args.args[3], expected_keyboard)
                service.stop()
                service.inline_executor.shutdown(wait=True)

    def test_single_approval_and_denial_bind_to_the_current_application(self):
        for action in ("approve", "deny"):
            for change in ("renewed", "legacy", "current"):
                for language in bot.PUBLIC_TEXT:
                    with self.subTest(action=action, change=change, language=language), tempfile.TemporaryDirectory() as directory:
                        store = bot.ACLStore(Path(directory) / "acl.json", 100)
                        store.set_language(100, language)
                        store.observe({"id": 200})
                        store.request_access(200, now=1.0)
                        row = bot.pending_keyboard(store.pending())["inline_keyboard"][0]
                        data = row[0 if action == "approve" else 1]["callback_data"]
                        self.assertLessEqual(len(data.encode()), 64)
                        if change == "renewed":
                            store.deny(200)
                            store.request_access(200, now=2.0)
                        elif change == "legacy":
                            data = f"{action}:200:0"
                        before = store.pending()
                        service = bot.Bot(MagicMock(), store)
                        service.handle_callback({"id": "check", "data": data, "from": {"id": 100},
                                                 "message": {"message_id": 1, "chat": {"id": 100}}})
                        if change == "current":
                            self.assertFalse(store.pending())
                            self.assertEqual(store.is_allowed(200), action == "approve")
                        else:
                            self.assertEqual(store.pending(), before)
                            self.assertEqual(store.quota(200), 0)
                            with bot.language_scope(language):
                                service.api.answer_callback.assert_called_with("check", bot.admin_text("requests_changed"), alert=True)
                        service.stop()
                        service.inline_executor.shutdown(wait=True)
        with tempfile.TemporaryDirectory() as directory:
            store = bot.ACLStore(Path(directory) / "acl.json", 100)
            store.request_access(200, now=2.0)
            with patch.object(store, "_save") as save:
                self.assertFalse(store.approve(200, requested_at=1.0))
                self.assertFalse(store.deny(200, requested_at=1.0))
                save.assert_not_called()
            record = {"user_id": bot.MAX_TELEGRAM_USER_ID, "requested_at": 1790999999.1234567}
            for button in bot.pending_keyboard([record])["inline_keyboard"][0]:
                self.assertLessEqual(len(button["callback_data"].encode()), 64)

    def test_invalid_acl_booleans_are_rejected_and_valid_backup_is_used(self):
        for setting in ("external_access_enabled", "ordinary_user_cookies_enabled", "auto_approve_enabled"):
            for value in ("false", 0, 1, None, [], {}):
                with self.subTest(setting=setting, value=value):
                    store = bot.ACLStore.__new__(bot.ACLStore)
                    with self.assertRaises(ValueError):
                        store._apply_state({"users": {}, "pending_applications": {}, setting: value}, 1)
                    with self.assertRaises(ValueError):
                        store._apply_state({"users": {"100": {"debug_mode": value}}, "pending_applications": {}}, 1)
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "acl.json"
            store = bot.ACLStore(path, 100)
            store.toggle_external_access(100)
            store._save()
            payload = json.loads(path.read_text(encoding="utf-8"))
            payload["external_access_enabled"] = "false"
            path.write_text(json.dumps(payload), encoding="utf-8")
            with self.assertLogs(bot.LOG, level="ERROR"):
                recovered = bot.ACLStore(path, 100)
            self.assertFalse(recovered.external_access_enabled)
            self.assertTrue(list(Path(directory).glob("acl.json.corrupt-*")))
            path.write_text(json.dumps(payload), encoding="utf-8")
            recovered.backup_path.write_text(json.dumps(payload), encoding="utf-8")
            before = path.read_bytes()
            with self.assertLogs(bot.LOG, level="ERROR"), self.assertRaises(RuntimeError):
                bot.ACLStore(path, 100)
            self.assertEqual(path.read_bytes(), before)
            self.assertEqual(recovered.backup_path.read_bytes(), before)

    def test_failed_job_retries_notice_without_reprocessing_or_recharging(self):
        with tempfile.TemporaryDirectory() as directory:
            store = bot.ACLStore(Path(directory) / "acl.json", 100)
            store.add(200)
            job = (200, 42, 200, "https://x.com/test/status/123")
            store.consume(200, job=job)
            api = MagicMock()
            api.send_message.side_effect = [bot.TelegramAPIError("sendMessage", 503), None]
            service = bot.Bot(api, store)
            service.process_url = MagicMock(side_effect=RuntimeError("temporary failure"))
            with patch.object(service.stop_event, "wait", return_value=False) as delay:
                service.workers[0].start()
                deadline = bot.time.monotonic() + 3
                while service.jobs.unfinished_tasks and bot.time.monotonic() < deadline:
                    bot.time.sleep(0.01)
                service.stop()
                service.workers[0].join(timeout=2)
                self.assertEqual(service.jobs.unfinished_tasks, 0)
                delay.assert_called_with(5)
            self.assertEqual(api.send_message.call_count, 2)
            service.process_url.assert_called_once_with(*job)
            self.assertFalse(store.data["pending_jobs"])
            self.assertEqual(store.data["users"]["200"]["usage_count"], 1)
            service.inline_executor.shutdown(wait=True)

    def test_failed_job_shutdown_interrupts_retry_and_preserves_pending_job(self):
        with tempfile.TemporaryDirectory() as directory:
            store = bot.ACLStore(Path(directory) / "acl.json", 100)
            job = (100, 42, 100, "https://x.com/test/status/123")
            store.consume(100, job=job)
            api = MagicMock()
            service = bot.Bot(api, store)
            service.process_url = MagicMock(side_effect=RuntimeError("temporary failure"))
            def fail(*args, **kwargs):
                service.stop()
                raise bot.TelegramAPIError("sendMessage", 503)
            api.send_message.side_effect = fail
            service.workers[0].start()
            service.workers[0].join(timeout=2)
            self.assertFalse(service.workers[0].is_alive())
            self.assertEqual(len(store.data["pending_jobs"]), 1)
            self.assertEqual(api.send_message.call_count, 1)
            service.inline_executor.shutdown(wait=True)

    def test_job_finalization_failure_never_resends_successful_media(self):
        with tempfile.TemporaryDirectory() as directory:
            store = bot.ACLStore(Path(directory) / "acl.json", 100)
            job = (100, 42, 100, "https://x.com/test/status/123")
            store.consume(100, job=job)
            service = bot.Bot(MagicMock(), store)
            service.process_url = MagicMock()
            finish = store.finish_job
            calls = []
            def interrupted(*args):
                calls.append(args)
                if len(calls) == 1:
                    raise OSError("temporary storage failure")
                finish(*args)
            with patch.object(store, "finish_job", side_effect=interrupted), patch.object(service.stop_event, "wait", return_value=False):
                service.workers[0].start()
                deadline = bot.time.monotonic() + 3
                while service.jobs.unfinished_tasks and bot.time.monotonic() < deadline:
                    bot.time.sleep(0.01)
                service.stop()
                service.workers[0].join(timeout=2)
            self.assertEqual(service.jobs.unfinished_tasks, 0)
            service.process_url.assert_called_once_with(*job)
            service.api.send_message.assert_not_called()
            self.assertFalse(store.data["pending_jobs"])
            service.inline_executor.shutdown(wait=True)

    def test_navigation_is_silent_and_menu_labels_align_in_all_languages(self):
        for language in ("zh-cn", "zh", "en", "ja"):
            with self.subTest(language=language), tempfile.TemporaryDirectory() as directory:
                store = bot.ACLStore(Path(directory) / "acl.json", 100)
                store.set_language(100, language)
                service = bot.Bot(MagicMock(), store)
                for action in ("noop:0", "userspage:0", "requestspage:0", "nav:main"):
                    service.handle_callback({"id": "navigate", "data": action, "from": {"id": 100},
                                             "message": {"message_id": 1, "chat": {"id": 100}}})
                    service.api.answer_callback.assert_called_with("navigate", "")
                with bot.language_scope(language):
                    cookie_rows = bot.cookie_menu_keyboard()["inline_keyboard"]
                    self.assertTrue(cookie_rows[1][0]["text"].startswith("🍪 "))
                    self.assertEqual(cookie_rows[-1][0]["text"], f'↩️ {bot.admin_text("back")}')
                    self.assertIn(bot.admin_text("default_limit"), bot.admin_text("default_quota"))
                    if language in ("zh", "zh-cn"):
                        self.assertNotIn("Owner", bot.public_help_text(language))
                service.stop()

    def test_stale_approval_never_changes_quota_or_creates_users(self):
        with tempfile.TemporaryDirectory() as directory:
            store = bot.ACLStore(Path(directory) / "acl.json", 100)
            for quota in (75, 0, -1, None):
                store.set_quota(200, quota)
                before = store.path.read_bytes()
                with patch.object(store, "_save") as save:
                    self.assertFalse(store.approve(200))
                    self.assertFalse(store.approve(999))
                    save.assert_not_called()
                self.assertEqual(store.quota(200), quota)
                self.assertFalse(store.has_user(999))
                self.assertEqual(store.path.read_bytes(), before)
            service = bot.Bot(MagicMock(), store)
            store.set_quota(200, 75)
            service.handle_callback({"id": "stale", "data": "approve:200:0",
                                     "from": {"id": 100}, "message": {"message_id": 1, "chat": {"id": 100}}})
            self.assertEqual(store.quota(200), 75)
            service.api.send_message.assert_not_called()
            service.api.answer_callback.assert_called_with("stale", bot.admin_text("approve_missing"), alert=True)
            service.stop()

    def test_stale_batch_rejects_unseen_and_renewed_applications(self):
        for change in ("approved", "renewed", "legacy"):
            with self.subTest(change=change), tempfile.TemporaryDirectory() as directory:
                store = bot.ACLStore(Path(directory) / "acl.json", 100)
                for user_id in range(200, 225):
                    store.observe({"id": user_id})
                    store.request_access(user_id)
                callback = bot.pending_keyboard(store.pending())["inline_keyboard"][-3][0]["callback_data"]
                self.assertLessEqual(len(callback.encode()), 64)
                if change == "approved":
                    for user_id in range(200, 220):
                        store.approve(user_id)
                elif change == "renewed":
                    store.deny(200)
                    store.request_access(200)
                else:
                    callback = "approvepage:0"
                before = (store.export_access(), store.pending())
                service = bot.Bot(MagicMock(), store)
                service.handle_callback({"id": "stale", "data": callback, "from": {"id": 100},
                                         "message": {"message_id": 1, "chat": {"id": 100}}})
                self.assertEqual((store.export_access(), store.pending()), before)
                service.api.send_message.assert_not_called()
                service.api.answer_callback.assert_called_with("stale", bot.admin_text("requests_changed"), alert=True)
                service.stop()

    def test_leaving_input_clears_all_modes_without_changing_access(self):
        transitions = ("/start", "/cancel", "nav:main", "nav:users", "public:language", "lang:en",
                       "statusrefresh:0", "userspage:0", "requestspage:0", "quotamenu:300")
        for actor in (100, 200):
            for transition in transitions:
                with self.subTest(actor=actor, transition=transition), tempfile.TemporaryDirectory() as directory:
                    store = bot.ACLStore(Path(directory) / "acl.json", 100)
                    store.set_quota(200, None)
                    service = bot.Bot(MagicMock(), store)
                    service.pending_cookie_uploads.add(actor)
                    service.pending_user_searches.add(actor)
                    service.pending_default_quotas[actor] = None
                    service.pending_bulk_quotas[actor] = None
                    if transition.startswith("/"):
                        service.handle_update({"message": {"message_id": 1, "chat": {"id": actor},
                                                           "from": {"id": actor}, "text": transition}})
                    else:
                        service.handle_callback({"id": "leave", "data": transition, "from": {"id": actor},
                                                 "message": {"message_id": 1, "chat": {"id": actor}}})
                    self.assertNotIn(actor, service.pending_cookie_uploads)
                    self.assertNotIn(actor, service.pending_user_searches)
                    self.assertNotIn(actor, service.pending_default_quotas)
                    self.assertNotIn(actor, service.pending_bulk_quotas)
                    self.assertIsNone(store.quota(200))
                    self.assertEqual(store.owner_id, 100)
                    service.stop()

    def test_cookie_failure_notification_is_serialized_and_retryable(self):
        with tempfile.TemporaryDirectory() as directory:
            store = bot.ACLStore(Path(directory) / "acl.json", 100)
            service = bot.Bot(MagicMock(), store)
            path = Path(directory) / "cookie-alert.json"
            due, record = bot.cookie_alert_due, bot.record_cookie_alert
            gate = bot.threading.Barrier(4)
            def notify():
                gate.wait(timeout=5)
                service.notify_cookie_failure()
            with patch.object(bot, "cookie_alert_due", side_effect=lambda: due(path)), patch.object(
                bot, "record_cookie_alert", side_effect=lambda: record(path)
            ):
                workers = [bot.threading.Thread(target=notify) for _ in range(4)]
                for worker in workers:
                    worker.start()
                for worker in workers:
                    worker.join(timeout=5)
                    self.assertFalse(worker.is_alive())
                service.api.send_message.assert_called_once()
                path.unlink()
                service.api.send_message.side_effect = RuntimeError("send failed")
                with self.assertLogs(bot.LOG, level="ERROR"):
                    service.notify_cookie_failure()
                self.assertFalse(path.exists())
                service.api.send_message.side_effect = None
                service.notify_cookie_failure()
                self.assertTrue(path.exists())
                self.assertFalse(list(Path(directory).glob("*.tmp")))
            service.stop()

    @unittest.skipIf(os.name == "nt", "Windows file readers prevent atomic replacement")
    def test_exports_remain_complete_during_writes(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "acl.json"
            store = bot.ACLStore(path, 100)
            store.add(200)
            def writer():
                for quota in range(1, 40):
                    store.set_quota(200, quota)
            thread = bot.threading.Thread(target=writer)
            thread.start()
            try:
                for _ in range(80):
                    snapshot = bot.ACLStore.read_access_snapshot(path)
                    self.assertEqual(len(snapshot["users"]), 2)
                    self.assertIn(snapshot["users"][1]["quota"], [50, *range(1, 40)])
            finally:
                thread.join()
            self.assertEqual(bot.ACLStore.read_access_snapshot(path)["users"][1]["quota"], 39)

    def test_disk_failure_does_not_acknowledge_update(self):
        with tempfile.TemporaryDirectory() as directory:
            store = bot.ACLStore(Path(directory) / "acl.json", 100)
            api = MagicMock()
            api.call.return_value = [{"update_id": 42}]
            service = bot.Bot(api, store)
            service.workers = []
            service.handle_update = MagicMock(side_effect=OSError("disk full"))
            with patch.object(bot, "READY_PATH", Path(directory) / "ready.json"), \
                 patch.object(bot, "load_update_offset", return_value=0), patch.object(bot, "save_update_offset") as save, patch.object(bot, "cleanup_stale_media"):
                with self.assertRaises(OSError):
                    service.start()
                save.assert_not_called()
                self.assertTrue((Path(directory) / "ready.json").is_file())
            service.stop()

    def test_export_is_read_only(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "acl.json"
            store = bot.ACLStore(path, 100)
            store.add(200)
            before = (path.read_bytes(), path.stat().st_mtime_ns)
            with patch.object(bot.ACLStore, "_save", side_effect=AssertionError("write")):
                snapshot = bot.ACLStore.read_access_snapshot(path)
            self.assertEqual(before, (path.read_bytes(), path.stat().st_mtime_ns))
            store.ban(200)
            newer = bot.ACLStore.read_access_snapshot(path)
            self.assertEqual(snapshot["users"][1]["quota"], 50)
            self.assertEqual(newer["users"][1]["quota"], -1)

    def test_pending_job_survives_restart_without_second_charge(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "acl.json"
            store = bot.ACLStore(path, 100)
            store.add(200)
            job = (200, 42, 200, "https://x.com/test/status/123")
            self.assertTrue(store.consume(200, job=job)[0])
            restored = bot.ACLStore(path, 100)
            service = bot.Bot(MagicMock(), restored)
            self.assertEqual(service.jobs.get_nowait(), job)
            self.assertFalse(restored.consume(200, job=job)[0])
            self.assertEqual(restored.data["users"]["200"]["usage_count"], 1)
            restored.finish_job(200, 42)
            self.assertFalse(bot.ACLStore(path, 100).data["pending_jobs"])
            service.stop()

    def test_permanent_delivery_failure_discards_pending_job(self):
        with tempfile.TemporaryDirectory() as directory:
            store = bot.ACLStore(Path(directory) / "acl.json", 100)
            job = (100, 42, 100, "https://x.com/test/status/123")
            self.assertTrue(store.consume(100, job=job)[0])
            api = MagicMock()
            api.send_message.side_effect = bot.TelegramAPIError("sendMessage", 403)
            service = bot.Bot(api, store)
            service.process_url = MagicMock(side_effect=RuntimeError("delivery failed"))
            service.workers[0].start()
            service.jobs.join()
            service.stop()
            service.workers[0].join(timeout=2)
            self.assertFalse(store.data["pending_jobs"])

    def test_full_inline_slots_do_not_charge(self):
        with tempfile.TemporaryDirectory() as directory:
            store = bot.ACLStore(Path(directory) / "acl.json", 100)
            store.add(200)
            service = bot.Bot(MagicMock(), store)
            for _ in range(bot.INLINE_MAX_PENDING):
                self.assertTrue(service.inline_slots.acquire(blocking=False))
            service.handle_inline_query({"id": "test", "from": {"id": 200},
                "query": "https://x.com/test/status/123"})
            self.assertEqual(store.data["users"]["200"]["usage_count"], 0)
            service.stop()

    def test_revocation_blocks_fetch_and_delivery(self):
        with tempfile.TemporaryDirectory() as directory, patch.object(bot, "TMP_DIR", Path(directory)):
            store = bot.ACLStore(Path(directory) / "acl.json", 100)
            store.add(200)
            api = MagicMock()
            service = bot.Bot(api, store)
            store.ban(200)
            with patch.object(bot, "fetch_fxtwitter") as fetch:
                service.process_url(200, 1, 200, "https://x.com/test/status/123")
                fetch.assert_not_called()
            store.add(200)
            def revoke(*args, **kwargs):
                store.ban(200)
                return [], "", False
            with patch.object(bot, "fetch_fxtwitter", return_value=None), patch.object(
                bot, "fetch_tweet_text", return_value=("text", "author", "https://x.com/test")
            ), patch.object(bot, "download_media", side_effect=revoke):
                service.process_url(200, 1, 200, "https://x.com/test/status/123")
            api.send_message.assert_not_called()
            api.send_previews.assert_not_called()
            api.send_documents.assert_not_called()
            service.stop()


class URLTests(unittest.TestCase):
    def test_normalizes_x_url(self):
        self.assertEqual(
            bot.normalize_status_url("see https://x.com/user_1/status/12345?s=20"),
            "https://x.com/user_1/status/12345",
        )

    def test_rejects_non_status_url(self):
        self.assertIsNone(bot.normalize_status_url("https://x.com/home"))

    def test_rejects_lookalike_host(self):
        self.assertIsNone(
            bot.normalize_status_url("https://x.com.example.org/user/status/12345")
        )

    def test_oembed_parser_keeps_only_tweet_body(self):
        parser = bot.TextExtractor()
        parser.feed(
            '<blockquote><p>第一行<br>第二行 <a>pic.twitter.com/abc123</a></p>'
            '— 作者 (@name) <a>August 28, 2026</a></blockquote>'
        )
        text = " ".join(parser.parts).replace(" \n ", "\n")
        text = bot.re.sub(r"(?:https?://)?pic\.twitter\.com/\S+", "", text).strip()
        self.assertEqual(text, "第一行\n第二行")


class ConfigurationCLITests(unittest.TestCase):
    @unittest.skipUnless(os.name != "nt" and getattr(os, "geteuid", lambda: -1)() == 0
                         and Path("/run/systemd/system").exists(), "requires Linux root and systemd")
    def test_environment_parser_and_writer_match_systemd(self):
        text = "A=Owner's contact\nB='line  \nnext'\nC=\"one\\q\\$\\`\"\nD=one\\\n  two\nE=one\\  \nF=\"tail  \"\n"
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "settings.env"
            path.write_text(text, encoding="utf-8")
            with patch.object(config_cli, "ENV_PATH", path):
                expected = config_cli.load_env()
                for saved in (False, True):
                    if saved:
                        config_cli.save_env(expected)
                    result = subprocess.run([
                        "systemd-run", "--quiet", "--wait", "--pipe", "--collect",
                        f"--property=EnvironmentFile={path}", sys.executable, "-c",
                        "import json,os; print(json.dumps({k:os.environ[k] for k in 'ABCDEF'}))",
                    ], capture_output=True, text=True)
                    self.assertEqual(result.returncode, 0, result.stderr)
                    self.assertEqual(json.loads(result.stdout), expected)

    def test_environment_file_literal_quotes_continuations_and_multiline_values(self):
        text = "OWNER_CONTACT_LABEL=Owner's contact\nLITERAL=one\"two\nJOIN=one\\\n  two\nSINGLE='line  \nnext\\value'\nDOUBLE=\"line\\\nnext\\q\\$\\`\"\nTRAIL=one  \nQUOTED=\"one  \" \n"
        expected = {"OWNER_CONTACT_LABEL": "Owner's contact", "LITERAL": 'one"two',
                    "JOIN": "one  two", "SINGLE": "line  \nnext\\value",
                    "DOUBLE": "linenext\\q$`", "TRAIL": "one", "QUOTED": "one  "}
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "settings.env"
            path.write_text(text, encoding="utf-8")
            with patch.object(config_cli, "ENV_PATH", path):
                self.assertEqual(config_cli.load_env(), expected)
                config_cli.save_env(expected)
                self.assertEqual(config_cli.load_env(), expected)
                for broken in ("X='unfinished", "X=unfinished\\"):
                    path.write_text(broken, encoding="utf-8")
                    with self.assertRaises(ValueError):
                        config_cli.load_env()

    def test_env_quotes_spaces_and_special_values_round_trip(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "settings.env"
            path.write_text(' # comment\n; comment\n DEFAULT_DAILY_LIMIT = "100" \nOWNER_USER_ID=\'200\'\nOWNER_CONTACT_LABEL=Two  words # literal\n', encoding="utf-8")
            with patch.object(config_cli, "ENV_PATH", path):
                values = config_cli.load_env()
                self.assertEqual(config_cli.default_limit_status(values, {}), (100, "env"))
                self.assertEqual(values["OWNER_CONTACT_LABEL"], "Two  words # literal")
                with patch.object(config_cli, "ACLStore") as store:
                    config_cli.acl_store(values)
                    store.assert_called_once_with(config_cli.STATE_PATH, 200)
                values["OWNER_CONTACT_LABEL"] = 'Owner\'s "contact" \\ example'
                config_cli.save_env(values)
                self.assertEqual(config_cli.load_env(), values)

    def test_status_returns_failure_for_an_inactive_service(self):
        with tempfile.TemporaryDirectory() as temporary, patch.object(config_cli.os, "geteuid", return_value=0, create=True), patch.object(config_cli.sys, "argv", ["config", "status"]), patch.object(config_cli, "load_env", return_value={}), patch.object(config_cli, "STATE_PATH", Path(temporary) / "acl.json"), patch.object(config_cli, "COOKIE_PATH", Path(temporary) / "cookies.txt"), patch("builtins.print"):
            for code in (0, 3, 4):
                with patch.object(config_cli.subprocess, "run", return_value=subprocess.CompletedProcess([], code)):
                    self.assertEqual(config_cli.main(), code)

    def test_verify_rejects_inactive_service_and_zero_pid(self):
        bash = "C:/Program Files/Git/bin/bash.exe" if os.name == "nt" else shutil.which("bash")
        if not bash:
            self.skipTest("Requires bash")
        script = (Path(__file__).parent / "verify_deploy.sh").read_text(encoding="utf-8")
        check = script.split('echo "PROCESS_NETWORK"\n', 1)[1]
        for active, pid, expected in ((0, 42, 0), (1, 0, 1), (0, 0, 1), (1, 42, 1)):
            shell = (f'SERVICE=test; text_rc=0; media_rc=0; state_rc=0\n'
                     f'systemctl() {{ if [[ $1 == show ]]; then echo {pid}; else return {active}; fi; }}\n'
                     'ss() { return 0; }\nx-tweet-bot-config() { return 0; }\n' + check)
            result = subprocess.run([bash, "-s"], input=shell.encode(), capture_output=True)
            self.assertEqual(result.returncode, expected, result.stderr)

    def test_deployment_text_check_accepts_escaped_and_truncated_author_names(self):
        script = (Path(__file__).parent / "verify_deploy.sh").read_text(encoding="utf-8")
        text_check = script.split('echo "TEXT_TEST"\n', 1)[1].split("<<'PY'\n", 1)[1].split("\nPY", 1)[0]
        for name in ("A & <B>", 'Author "Name"', "A" * 2000):
            with self.subTest(name=name[:20]), patch.object(bot, "fetch_fxtwitter", return_value={
                "text": "Test post", "author": {"name": name, "screen_name": "example"}
            }), patch.object(sys, "argv", ["verify", "https://x.com/example/status/123"]), patch("builtins.print"):
                exec(compile(text_check, "verify_deploy.sh:TEXT_TEST", "exec"), {})

    def test_deployment_timezone_and_reset_read_quoted_values(self):
        bash = shutil.which("bash")
        if os.name == "nt" and Path("C:/Program Files/Git/bin/bash.exe").exists():
            bash = "C:/Program Files/Git/bin/bash.exe"
        if not bash:
            self.skipTest("Requires bash")
        script = (Path(__file__).parent / "verify_deploy.sh").read_text(encoding="utf-8")
        header = script.split('if [[ -n $TEST_URL ]]; then', 1)[0]
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "settings.env"
            for quote in ('"', "'", ""):
                with self.subTest(quote=quote):
                    path.write_text(f"  BOT_TIMEZONE = {quote}Asia/Tokyo{quote}  \n  DAILY_RESET_HOUR = {quote}6{quote}  \n", encoding="utf-8")
                    shell = header.replace("/etc/x-tweet-telegram-bot.env", shlex.quote(path.as_posix()))
                    shell += '\nprintf "%s\\n" "$BOT_TIMEZONE" "$DAILY_RESET_HOUR"\n'
                    result = subprocess.run([bash, "-s"], input=shell.encode(), capture_output=True)
                    self.assertEqual(result.returncode, 0, result.stderr.decode(errors="replace"))
                    self.assertEqual(result.stdout.decode().splitlines(), ["Asia/Tokyo", "6"])
        self.assertIn('DAILY_RESET_HOUR="$DAILY_RESET_HOUR"', script)

    @unittest.skipIf(os.name == "nt", "Requires POSIX permissions and bash")
    def test_deployment_runtime_permissions_do_not_inherit_private_umask(self):
        script = (Path(__file__).parent / "deploy.sh").read_text(encoding="utf-8")
        provision = 'export UV_PYTHON_INSTALL_DIR' + script.split('export UV_PYTHON_INSTALL_DIR', 1)[1].split('\nPYTHONPATH=', 1)[0]
        with tempfile.TemporaryDirectory() as directory:
            shell = '''set -eu
umask 077
INSTALL_DIR=$1
SOURCE_DIR=$1
uv() {
  if [ "$1" = python ]; then mkdir -p "$UV_PYTHON_INSTALL_DIR/runtime"; fi
  if [ "$1" = venv ]; then mkdir -p "$4/bin" "$4/lib"; fi
}
''' + provision + '''
for path in "$UV_PYTHON_INSTALL_DIR/runtime" "$candidate_venv/bin" "$candidate_venv/lib"; do
  test "$(stat -c %a "$path")" = 755
done
test "$(umask)" = 0077
'''
            result = subprocess.run(["bash", "-s", "--", directory], input=shell, capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stderr)
        self.assertLess(script.index('install -o root -g root -m 0600 /dev/null'), script.index('cat >/etc/x-tweet-telegram-bot.env'))
        self.assertLess(script.index('runuser -u x-tweet-bot'), script.index('systemctl stop "$SERVICE"\nfi'))

    def test_save_env_is_atomic_and_preserves_existing_values_on_failure(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "settings.env"
            path.write_text('BOT_TIMEZONE="Asia/Tokyo"\nWORKER_COUNT=4\n', encoding="utf-8")
            before = path.read_bytes()
            with patch.object(config_cli, "ENV_PATH", path):
                values = config_cli.load_env()
                for failed_operation in ("replace", "fsync"):
                    target = patch.object(Path, "replace", side_effect=OSError("interrupted")) if failed_operation == "replace" else patch.object(bot.os, "fsync", side_effect=OSError("interrupted"))
                    with target, self.assertRaises(OSError):
                        config_cli.save_env({**values, "WORKER_COUNT": "2"})
                    self.assertEqual(path.read_bytes(), before)
                    self.assertFalse(list(Path(directory).glob("*.tmp")))
                config_cli.save_env(values)
                self.assertEqual(config_cli.load_env(), values)
                if os.name != "nt":
                    self.assertEqual(path.stat().st_mode & 0o777, 0o600)

    def test_cli_cookies_share_bot_validation_and_preserve_old_file_on_error(self):
        with tempfile.TemporaryDirectory() as directory:
            source, destination, alert = [Path(directory) / name for name in ("input.txt", "cookies.txt", "alert.json")]
            destination.write_text("previous", encoding="utf-8")
            alert.write_text("previous-alert", encoding="utf-8")
            good = b"\xef\xbb\xbf# Netscape HTTP Cookie File\r\n.x.com\tTRUE\t/\tTRUE\t0\tauth_token\tYOUR_COOKIE_VALUE\r\n"
            cases = (b"", b"# Netscape HTTP Cookie File\n", b"# Netscape HTTP Cookie File\n\xff", b"x" * (bot.MAX_COOKIE_BYTES + 1), good)
            for content in cases:
                source.write_bytes(content)
                with patch.object(config_cli.os, "geteuid", return_value=0, create=True), patch.object(config_cli.sys, "argv", ["config", "set-cookies", str(source)]), patch.object(config_cli, "load_env", return_value={}), patch.object(config_cli, "COOKIE_PATH", destination), patch.object(config_cli, "COOKIE_ALERT_PATH", alert), patch.object(config_cli.shutil, "chown", create=True) as chown, patch.object(config_cli, "restart") as restart:
                    if content != good:
                        with self.assertRaises(SystemExit):
                            config_cli.main()
                        self.assertEqual(destination.read_text(), "previous")
                        self.assertTrue(alert.exists())
                        chown.assert_not_called()
                        restart.assert_not_called()
                    else:
                        self.assertEqual(config_cli.main(), 0)
                        self.assertEqual(destination.read_text(), bot.validate_cookie_file(content))
                        self.assertFalse(alert.exists())
                        chown.assert_called_once_with(destination, user="x-tweet-bot", group="x-tweet-bot")
                        restart.assert_called_once()
                        if os.name != "nt":
                            self.assertEqual(destination.stat().st_mode & 0o777, 0o600)

    def test_status_reports_effective_default_and_source_without_writing(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "acl.json"
            for state, expected in (({"users": {}, "default_daily_limit": 100}, "default_daily_limit=100 source=acl"), ({"users": {}}, "default_daily_limit=75 source=env")):
                path.write_text(json.dumps(state), encoding="utf-8")
                before = path.read_bytes()
                with patch.object(config_cli.os, "geteuid", return_value=0, create=True), patch.object(config_cli.sys, "argv", ["config", "status"]), patch.object(config_cli, "load_env", return_value={"DEFAULT_DAILY_LIMIT": "75"}), patch.object(config_cli, "STATE_PATH", path), patch.object(config_cli, "COOKIE_PATH", Path(temporary) / "cookies.txt"), patch.object(config_cli.subprocess, "run", return_value=subprocess.CompletedProcess([], 0)), patch("builtins.print") as output:
                    self.assertEqual(config_cli.main(), 0)
                    output.assert_any_call(expected)
                self.assertEqual(path.read_bytes(), before)
            for invalid in (0, 100001, True, "100", None):
                path.write_text(json.dumps({"default_daily_limit": invalid}), encoding="utf-8")
                before = path.read_bytes()
                with patch.object(config_cli.os, "geteuid", return_value=0, create=True), patch.object(config_cli.sys, "argv", ["config", "status"]), patch.object(config_cli, "load_env", return_value={}), patch.object(config_cli, "STATE_PATH", path), patch.object(config_cli, "COOKIE_PATH", Path(temporary) / "cookies.txt"), patch("builtins.print") as output:
                    self.assertEqual(config_cli.main(), 1)
                    output.assert_any_call("state=invalid")
                self.assertEqual(path.read_bytes(), before)

    def test_export_uses_configured_environment_default_without_writing(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "acl.json"
            bot.ACLStore(path, 100)
            before = path.read_bytes()
            with patch.object(config_cli.os, "geteuid", return_value=0, create=True), patch.object(config_cli.sys, "argv", ["config", "export-access"]), patch.object(config_cli, "load_env", return_value={"DEFAULT_DAILY_LIMIT": "75"}), patch.object(config_cli, "STATE_PATH", path), patch.object(config_cli, "APP_DIR", Path(__file__).parent), patch("builtins.print") as output:
                self.assertEqual(config_cli.main(), 0)
                snapshot = json.loads(output.call_args.args[0])
            self.assertEqual(snapshot["default_daily_limit"], 75)
            self.assertEqual(snapshot["default_daily_limit_updated_at"], 0)
            self.assertEqual(path.read_bytes(), before)

    def test_verify_deploy_checks_default_limit_in_primary_and_backup(self):
        script = (Path(__file__).parent / "verify_deploy.sh").read_text(encoding="utf-8")
        validator = script.split('echo "STATE_JSON"\n', 1)[1].split("<<'PY'\n", 1)[1].split("\nPY", 1)[0]
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "acl.json"
            base = {"users": {}, "pending_applications": {}}
            cases = [({}, 0), ({"default_daily_limit": 1}, 0), ({"default_daily_limit": 100000, "default_daily_limit_updated_at": 0}, 0)]
            cases += [({"default_daily_limit": value}, 1) for value in (0, 100001, True, "100", None)]
            cases += [({"default_daily_limit": 100, "default_daily_limit_updated_at": value}, 1) for value in (-1, True, "1", None)]
            cases += [({"default_daily_limit_updated_at": 1}, 1)]
            for values, code in cases:
                path.write_text(json.dumps({**base, **values}), encoding="utf-8")
                before = path.read_bytes()
                result = subprocess.run([sys.executable, "-B", "-"], input=validator, capture_output=True, text=True, env={**os.environ, "STATE_DIR": temporary, "PYTHONPATH": str(Path(__file__).parent)})
                self.assertEqual(result.returncode, code, values)
                self.assertEqual(path.read_bytes(), before)
            path.write_text(json.dumps(base), encoding="utf-8")
            path.with_name("acl.json.bak").write_text(json.dumps({**base, "default_daily_limit": 0}), encoding="utf-8")
            result = subprocess.run([sys.executable, "-B", "-"], input=validator, capture_output=True, text=True, env={**os.environ, "STATE_DIR": temporary, "PYTHONPATH": str(Path(__file__).parent)})
            self.assertEqual(result.returncode, 1)

    def test_owner_assignment_cannot_replace_claimed_owner(self):
        with tempfile.TemporaryDirectory() as temporary:
            state = Path(temporary) / "acl.json"
            state.write_text(json.dumps({"owner_id": 100}), encoding="utf-8")

            config_cli.validate_owner_assignment(state, 100)
            with self.assertRaisesRegex(SystemExit, "already claimed"):
                config_cli.validate_owner_assignment(state, 200)
            with self.assertRaisesRegex(SystemExit, "out of range"):
                config_cli.validate_owner_assignment(state, 0)

    def test_oembed_returns_canonical_author_profile_url(self):
        response = MagicMock()
        response.json.return_value = {
            "html": "<blockquote><p>Tweet body</p></blockquote>",
            "author_name": "NASA",
            "author_url": "https://twitter.com/NASA",
        }
        session = MagicMock()
        session.get.return_value = response

        with patch.object(bot, "http_session", return_value=session):
            text, author, author_url = bot.fetch_tweet_text(
                "https://x.com/NASA/status/123"
            )

        self.assertEqual((text, author), ("Tweet body", "NASA"))
        self.assertEqual(author_url, "https://x.com/NASA")

    def test_unavailable_sources_log_expected_status_without_tracebacks(self):
        url = "https://x.com/NASA/status/123"
        for fetch, status, expected, notices in (
            (bot.fetch_tweet_text, 403, ("", "", ""), 1),
            # FxTwitter and the vxTwitter fallback each log once.
            (bot.fetch_fxtwitter, 404, None, 2),
        ):
            with self.subTest(fetch=fetch.__name__), patch.object(
                bot, "http_session"
            ) as session, patch.object(bot.LOG, "info") as info, patch.object(
                bot.LOG, "exception"
            ) as exception:
                response = session.return_value.get.return_value
                response.status_code = status
                response.raise_for_status.side_effect = bot.requests.HTTPError(response=response)
                self.assertEqual(fetch(url), expected)
                self.assertEqual(info.call_count, notices)
                exception.assert_not_called()

    def test_vxtwitter_fills_in_when_fxtwitter_hides_a_post(self):
        vx_payload = {
            "tweetID": "123", "tweetURL": "https://twitter.com/Example/status/123",
            "text": "body", "user_name": "Example Name", "user_screen_name": "Example",
            "possibly_sensitive": False,
            "media_extended": [
                {"type": "video", "url": "https://video.twimg.com/a/vid/720x1280/v.mp4",
                 "thumbnail_url": "https://pbs.twimg.com/thumb.jpg",
                 "size": {"width": 720, "height": 1280}, "duration_millis": 9500},
                {"type": "image", "url": "https://pbs.twimg.com/media/p.jpg"},
            ],
        }

        def respond(status):
            response = MagicMock(status_code=status)
            if status >= 400:
                response.raise_for_status.side_effect = bot.requests.HTTPError(response=response)
            response.json.return_value = vx_payload
            return response

        for fx_status, sensitive in ((404, False), (500, False)):
            with self.subTest(fx_status=fx_status), patch.object(bot, "http_session") as session, \
                 patch.object(bot.LOG, "info"), patch.object(bot.LOG, "exception"):
                session.return_value.get.side_effect = [respond(fx_status), respond(200)]
                tweet = bot.fetch_fxtwitter("https://x.com/Example/status/123")
                urls = [call.args[0] for call in session.return_value.get.call_args_list]
                self.assertEqual(urls, ["https://api.fxtwitter.com/i/status/123",
                                        "https://api.vxtwitter.com/i/status/123"])
                self.assertEqual(tweet["source"], "vxtwitter")
                self.assertEqual(bot.sensitive_metadata(tweet), sensitive)
                self.assertEqual(bot.fxtwitter_tweet_url(tweet), "https://x.com/Example/status/123")
                self.assertEqual(bot.fxtwitter_text_author(tweet),
                                 ("body", "Example Name", "https://x.com/Example"))
                media = bot.fxtwitter_media(tweet)
                self.assertEqual([(item["type"], item["width"], item["duration"]) for item in media],
                                 [("video", 720, 9), ("photo", 0, 0)])
                self.assertEqual(bot.inline_thumbnail_url(media[0]), "https://pbs.twimg.com/thumb.jpg")
        with bot.language_scope("en"):
            self.assertIn("Method: vxTwitter Inline", bot.inline_caption("a", "", "t", "", True, "vxTwitter"))
            self.assertIn("Method: FxTwitter Inline", bot.inline_caption("a", "", "t", "", True))
            self.assertNotIn("Inline", bot.inline_caption("a", "", "t", "", False, "vxTwitter"))

    def test_vxtwitter_photos_and_invalid_payloads(self):
        tweet = bot.vxtwitter_to_fxtwitter({
            "tweetID": "5", "media_extended": [{"type": "image", "url": "https://pbs.twimg.com/media/p.jpg"}],
        })
        self.assertEqual(bot.fxtwitter_media(tweet)[0]["url"], "https://pbs.twimg.com/media/p.jpg?name=orig")
        self.assertEqual(bot.fxtwitter_tweet_url(tweet), "https://x.com/i/status/5")
        self.assertTrue(bot.sensitive_metadata(bot.vxtwitter_to_fxtwitter({"tweetID": "5", "possibly_sensitive": True})))
        for payload in ({}, {"tweetID": "abc"}, {"tweetID": "5", "media_extended": "bad"}):
            converted = bot.vxtwitter_to_fxtwitter(payload)
            self.assertTrue(converted is None or bot.fxtwitter_media(converted) == [])

    def test_vxtwitter_missing_post_page_is_not_logged_as_an_error(self):
        response = MagicMock(status_code=200)
        response.json.side_effect = bot.requests.JSONDecodeError("Expecting value", "<html>", 0)
        with patch.object(bot, "http_session") as session, patch.object(bot.LOG, "exception") as exception, \
             patch.object(bot.LOG, "info") as info:
            session.return_value.get.return_value = response
            self.assertIsNone(bot.fetch_vxtwitter("123"))
            info.assert_called_once_with("vxTwitter has no post data")
            exception.assert_not_called()

    def test_unexpected_source_http_failure_keeps_error_traceback(self):
        response = MagicMock(status_code=500)
        response.raise_for_status.side_effect = bot.requests.HTTPError(response=response)
        with patch.object(bot, "http_session") as session, patch.object(
            bot.LOG, "exception"
        ) as exception:
            session.return_value.get.return_value = response
            self.assertEqual(bot.fetch_tweet_text("https://x.com/NASA/status/123"), ("", "", ""))
            exception.assert_called_once_with("oEmbed text extraction failed")

    def test_author_profile_url_rejects_untrusted_or_invalid_values(self):
        self.assertEqual(bot.normalize_author_url("https://example.com/NASA"), "")
        self.assertEqual(bot.author_profile_url("invalid/name"), "")

    def test_caption_places_author_profile_url_on_first_line(self):
        text, author, author_url = bot.fxtwitter_text_author({
            "text": "Tweet body",
            "author": {"name": "NASA", "screen_name": "NASA"},
        })
        caption = bot.media_caption(
            author,
            author_url,
            text,
            "https://x.com/NASA/status/123",
        )

        self.assertEqual(
            caption.splitlines()[0],
            '<a href="https://x.com/NASA">NASA</a>:',
        )

    def test_caption_escapes_author_and_tweet_text(self):
        caption = bot.media_caption(
            "<b>Author</b>",
            "https://x.com/author",
            "one < two & three",
            "https://x.com/author/status/123",
        )

        self.assertIn(
            '<a href="https://x.com/author">&lt;b&gt;Author&lt;/b&gt;</a>:',
            caption,
        )
        self.assertIn("one &lt; two &amp; three", caption)
        self.assertNotIn("<b>Author</b>", caption)

    def test_caption_without_text_or_author_shows_url_once(self):
        url = "https://x.com/example/status/123"
        self.assertEqual(bot.tweet_html("", "", "", url, 1024), url)
        self.assertEqual(
            bot.tweet_html("", "", "", url, 1024, "No media"),
            url + "\n\nNo media",
        )


class ACLTests(unittest.TestCase):
    def test_invalid_empty_containers_recover_valid_backup_or_refuse_overwrite(self):
        for key in ("users", "pending_applications"):
            for invalid in ([], None, False, ""):
                with self.subTest(key=key, invalid=invalid), tempfile.TemporaryDirectory() as temporary:
                    path = Path(temporary) / "acl.json"
                    store = bot.ACLStore(path, 100)
                    store.set_quota(200, 75)
                    good = path.read_bytes()
                    store.backup_path.write_bytes(good)
                    bad = json.loads(good)
                    bad[key] = invalid
                    path.write_text(json.dumps(bad), encoding="utf-8")
                    with self.assertLogs(bot.LOG, level="ERROR"):
                        recovered = bot.ACLStore(path, 100)
                    self.assertEqual(recovered.quota(200), 75)
                    self.assertEqual(store.backup_path.read_bytes(), good)
                    path.write_text(json.dumps(bad), encoding="utf-8")
                    store.backup_path.write_bytes(path.read_bytes())
                    before = path.read_bytes()
                    with self.assertLogs(bot.LOG, level="ERROR"), self.assertRaises(RuntimeError):
                        bot.ACLStore(path, 100)
                    self.assertEqual(path.read_bytes(), before)
                    self.assertEqual(store.backup_path.read_bytes(), before)

    def test_save_does_not_replace_good_backup_with_bad_empty_container(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "acl.json"
            store = bot.ACLStore(path, 100)
            good = path.read_bytes()
            store.backup_path.write_bytes(good)
            path.write_text('{"users": [], "pending_applications": {}}', encoding="utf-8")
            with self.assertLogs(bot.LOG, level="ERROR"):
                store.observe({"id": 200})
            self.assertEqual(store.backup_path.read_bytes(), good)

    def test_default_limit_preserves_existing_users_and_applies_to_new_users(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "acl.json"
            store = bot.ACLStore(path, 100)
            for user_id, quota in ((200, 50), (201, 100), (202, 1500), (300, None), (400, 0), (500, -1)):
                store.set_quota(user_id, quota)
            store.observe({"id": 600, "first_name": "Pending"})
            store.request_access(600)
            store.consume(200)
            before = json.loads(json.dumps(store.data))
            store.set_default_daily_limit(100, 100)
            self.assertEqual([store.quota(user_id) for user_id in (200, 201, 202)], [50, 100, 1500])
            self.assertEqual(store.data["users"], before["users"])
            self.assertEqual(store.data["pending_applications"], before["pending_applications"])
            for field in ("usage_date", "usage_count"):
                self.assertEqual(store.data["users"]["200"][field], before["users"]["200"][field])
            for field in ("external_access_enabled", "ordinary_user_cookies_enabled", "auto_approve_enabled", "pending_jobs", "last_daily_report_date"):
                self.assertEqual(store.data[field], before[field])
            with patch.object(bot, "DEFAULT_DAILY_LIMIT", 75):
                store = bot.ACLStore(path, 100)
                self.assertEqual(store.default_daily_limit, 100)
            store.approve(600)
            store.toggle_auto_approve(100)
            self.assertEqual(store.request_access(700), "auto_approved")
            store.ensure_managed_user(800)
            store.ensure_managed_user(801, None)
            store.add(900)
            self.assertEqual([store.quota(user_id) for user_id in (600, 700, 800, 900)], [100] * 4)
            self.assertTrue(store.is_admin(801))
            self.assertEqual(store.export_access()["default_daily_limit"], 100)
            self.assertEqual(set(store.export_access()), {"version", "users", "default_daily_limit", "default_daily_limit_updated_at"})
            store.set_quota(250, 50)
            store.set_default_daily_limit(100, 200)
            self.assertEqual([store.quota(user_id) for user_id in (200, 201, 600, 700, 800, 900)], [50, 100, 100, 100, 100, 100])
            self.assertEqual([store.quota(user_id) for user_id in (202, 250)], [1500, 50])
            before_repeat = json.loads(json.dumps(store.data))
            store.set_default_daily_limit(100, 200)
            self.assertEqual(store.data, before_repeat)
            self.assertEqual(bot.ACLStore(path, 100).default_daily_limit, 200)

    def test_bulk_quota_updates_only_matching_regular_users_and_preserves_other_state(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "acl.json"
            store = bot.ACLStore(path, 100)
            for user_id, quota in ((200, 50), (201, 50), (202, 1500), (300, None), (400, 0), (500, -1)):
                store.set_quota(user_id, quota)
            store.request_access(600)
            store.observe({"id": 200, "first_name": "Example", "username": "example_user"})
            store.set_language(200, "ja")
            store.consume(200)
            store.set_default_daily_limit(100, 777)
            before = json.loads(json.dumps(store.data))
            targets = store.bulk_quota_targets(50)
            self.assertEqual(set(targets), {"200", "201"})
            self.assertEqual(store.bulk_set_quota(100, 50, 100, targets), 2)
            for key, record in before["users"].items():
                actual = store.data["users"][key]
                if key in targets:
                    self.assertEqual(actual, {**record, "quota": 100, "quota_updated_at": actual["quota_updated_at"]})
                    self.assertGreater(actual["quota_updated_at"], record["quota_updated_at"])
                else:
                    self.assertEqual(actual, record)
            for key in before.keys() - {"users"}:
                self.assertEqual(store.data[key], before[key])
            reloaded = bot.ACLStore(path, 100)
            normalized = json.loads(json.dumps(store.data))
            self.assertEqual(reloaded.data, normalized)
            reloaded.add(700)
            self.assertEqual(reloaded.quota(700), 777)
            self.assertEqual(reloaded.export_access()["default_daily_limit"], 777)

    def test_bulk_quota_rejects_invalid_values_unauthorized_and_changed_targets(self):
        with tempfile.TemporaryDirectory() as temporary:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            store.set_quota(200, 50)
            store.set_quota(300, None)
            expected = store.bulk_quota_targets(50)
            before = store.path.read_bytes()
            cases = ((300, 50, 100), (400, 50, 100), (100, 0, 100), (100, -1, 100),
                     (100, 50, 0), (100, 50, -1), (100, 100001, 100), (100, 50, 100001),
                     (100, True, 100), (100, 50, True), (100, "50", 100), (100, 50, "100"), (100, 50, 50))
            for actor, source, target in cases:
                with self.subTest(actor=actor, source=source, target=target), self.assertRaises(ValueError):
                    store.bulk_set_quota(actor, source, target, expected)
                self.assertEqual(store.path.read_bytes(), before)
            self.assertEqual(store.bulk_set_quota(100, 999, bot.MAX_DAILY_LIMIT, {}), 0)
            self.assertEqual(store.path.read_bytes(), before)
        for change in ("added", "different", "renewed", "blocked", "administrator"):
            with self.subTest(change=change), tempfile.TemporaryDirectory() as temporary:
                store = bot.ACLStore(Path(temporary) / "acl.json", 100)
                store.set_quota(200, 50)
                expected = store.bulk_quota_targets(50)
                store.set_quota(201 if change == "added" else 200,
                                {"added": 50, "different": 75, "renewed": 50, "blocked": -1, "administrator": None}[change])
                before = store.path.read_bytes()
                with self.assertRaises(ValueError):
                    store.bulk_set_quota(100, 50, 100, expected)
                self.assertEqual(store.path.read_bytes(), before)

    def test_default_limit_rejects_invalid_values_and_non_owner_without_changes(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "acl.json"
            store = bot.ACLStore(path, 100)
            store.set_quota(200, None)
            before = path.read_bytes()
            for actor, value in ((200, 100), (300, 100), (100, -1), (100, 0), (100, 100001), (100, True), (100, "100")):
                with self.subTest(actor=actor, value=value), self.assertRaises(ValueError):
                    store.set_default_daily_limit(actor, value)
                self.assertEqual(path.read_bytes(), before)
                self.assertEqual(store.default_daily_limit, bot.DEFAULT_DAILY_LIMIT)
            store.set_default_daily_limit(100, bot.MAX_DAILY_LIMIT)
            self.assertEqual(bot.ACLStore(path, 100).default_daily_limit, bot.MAX_DAILY_LIMIT)

    def test_default_limit_falls_back_to_environment_and_preserves_usage_when_lowered(self):
        with tempfile.TemporaryDirectory() as temporary, patch.object(bot, "DEFAULT_DAILY_LIMIT", 75):
            path = Path(temporary) / "acl.json"
            store = bot.ACLStore(path, 100)
            self.assertNotIn("default_daily_limit", store.data)
            self.assertEqual(store.default_daily_limit, 75)
            store.observe({"id": 200, "first_name": "Example", "username": "example"})
            store.set_language(200, "ja")
            store.add(200)
            self.assertEqual(store.quota(200), 75)
            for _ in range(3):
                store.consume(200)
            before = dict(store.data["users"]["200"])
            store.set_default_daily_limit(100, 1)
            self.assertEqual(store.data["users"]["200"], before)
            store.bulk_set_quota(100, 75, 1, store.bulk_quota_targets(75))
            self.assertEqual(store.consume(200), (False, 3, 1))
            self.assertEqual(store.data["users"]["200"], {**before, "quota": 1, "quota_updated_at": store.data["users"]["200"]["quota_updated_at"]})

    def test_acl_recovers_from_last_valid_backup_and_keeps_corrupt_primary(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "acl.json"
            store = bot.ACLStore(path, 100)
            store.set_quota(200, 50)
            store.set_language(200, "ja")
            self.assertTrue(path.with_name("acl.json.bak").exists())

            path.write_text("{broken", encoding="utf-8")
            recovered = bot.ACLStore(path, 100)

            self.assertEqual(recovered.quota(200), 50)
            self.assertTrue(list(Path(temporary).glob("acl.json.corrupt-*")))
            self.assertIsInstance(json.loads(path.read_text(encoding="utf-8")), dict)

    def test_acl_refuses_to_overwrite_when_primary_and_backup_are_invalid(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "acl.json"
            backup = path.with_name("acl.json.bak")
            path.write_text("broken-main", encoding="utf-8")
            backup.write_text("broken-backup", encoding="utf-8")

            with self.assertRaisesRegex(RuntimeError, "refusing to overwrite"):
                bot.ACLStore(path, 100)

            self.assertEqual(path.read_text(encoding="utf-8"), "broken-main")
            self.assertEqual(backup.read_text(encoding="utf-8"), "broken-backup")

    def test_access_snapshot_uses_newest_quota_timestamp(self):
        with tempfile.TemporaryDirectory() as temporary:
            first = bot.ACLStore(Path(temporary) / "first.json", 100)
            second = bot.ACLStore(Path(temporary) / "second.json", 100)
            first.set_quota(200, 50)
            older = first.export_access()
            second.import_access(older)
            second.set_quota(200, 200)
            newer = second.export_access()
            older_timestamp = next(
                item["updated_at"] for item in older["users"] if item["user_id"] == 200
            )
            next(
                item for item in newer["users"] if item["user_id"] == 200
            )["updated_at"] = older_timestamp + 1

            self.assertEqual(first.import_access(newer), 1)
            self.assertEqual(first.quota(200), 200)
            self.assertEqual(second.import_access(older), 0)
            self.assertEqual(second.quota(200), 200)

    def test_access_snapshot_restores_default_without_batch_updates_and_rejects_stale_default(self):
        with tempfile.TemporaryDirectory() as temporary:
            source = bot.ACLStore(Path(temporary) / "source.json", 100)
            target = bot.ACLStore(Path(temporary) / "target.json", 100)
            source.set_default_daily_limit(100, 100)
            snapshot = source.export_access()
            target.set_quota(200, 50)
            target.set_quota(201, 150)
            target.consume(200)
            before = json.loads(json.dumps(target.data))
            self.assertEqual(target.import_access(snapshot), 0)
            self.assertEqual(target.data["users"], before["users"])
            self.assertEqual(bot.ACLStore(target.path, 100).default_daily_limit, 100)
            target.add(202)
            self.assertEqual(target.quota(202), 100)
            target.set_default_daily_limit(100, 200)
            self.assertEqual(target.import_access(snapshot), 0)
            self.assertEqual(target.default_daily_limit, 200)
            legacy = {"version": 1, "users": []}
            target.import_access(legacy)
            self.assertEqual(target.default_daily_limit, 200)
            fresh = bot.ACLStore(Path(temporary) / "fresh.json", 100)
            fresh.import_access(bot.ACLStore.read_access_snapshot(target.path))
            self.assertEqual(fresh.default_daily_limit, 200)
            self.assertEqual(fresh.quota(201), 150)

    def test_access_snapshot_rejects_invalid_defaults_before_any_changes(self):
        with tempfile.TemporaryDirectory() as temporary:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            store.set_quota(200, 50)
            before = store.path.read_bytes()
            cases = [{"default_daily_limit": value} for value in (0, 100001, True, "100", None)]
            cases += [{"default_daily_limit": 100, "default_daily_limit_updated_at": value} for value in (-1, True, "1", None)]
            cases += [{"default_daily_limit_updated_at": 1}]
            for values in cases:
                with self.assertRaises(ValueError):
                    store.import_access({"version": 1, "users": [{"user_id": 200, "quota": 100, "updated_at": 2**63}], **values})
                self.assertEqual(store.path.read_bytes(), before)
                self.assertEqual(store.quota(200), 50)
                self.assertNotIn("default_daily_limit", store.data)

    def test_access_snapshot_only_changes_id_and_quota(self):
        with tempfile.TemporaryDirectory() as temporary:
            source = bot.ACLStore(Path(temporary) / "source.json", 100)
            target = bot.ACLStore(Path(temporary) / "target.json", 100)
            target.observe({"id": 200, "username": "local-name"}, now=100_000)
            source.observe({"id": 200, "username": "source-name"}, now=100_000)
            source.set_quota(200, 75)

            target.import_access(source.export_access())

            self.assertEqual(target.quota(200), 75)
            self.assertEqual(target.data["users"]["200"]["username"], "local-name")
            self.assertNotIn("usage_count", source.export_access()["users"][1])

    def test_access_snapshot_rejects_invalid_records_atomically(self):
        with tempfile.TemporaryDirectory() as temporary:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            snapshot = {
                "version": 1,
                "users": [
                    {"user_id": 200, "quota": 50, "updated_at": 1},
                    {"user_id": 300, "quota": 100001, "updated_at": 2},
                ],
            }
            with self.assertRaises(ValueError):
                store.import_access(snapshot)
            self.assertFalse(store.has_user(200))

    def test_maximum_daily_limit_survives_access_export_and_import(self):
        with tempfile.TemporaryDirectory() as temporary:
            source = bot.ACLStore(Path(temporary) / "source.json", 100)
            target = bot.ACLStore(Path(temporary) / "target.json", 100)
            source.set_quota(200, bot.MAX_DAILY_LIMIT)
            self.assertEqual(target.import_access(source.export_access()), 1)
            self.assertEqual(target.quota(200), bot.MAX_DAILY_LIMIT)

    def test_owner_and_allowlist(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "acl.json"
            store = bot.ACLStore(path, 100)
            self.assertTrue(store.is_allowed(100))
            self.assertFalse(store.is_allowed(200))
            store.add(200)
            self.assertTrue(store.is_allowed(200))
            store.remove(200)
            self.assertFalse(store.is_allowed(200))
            persisted = json.loads(path.read_text(encoding="utf-8"))
            self.assertEqual(persisted["owner_id"], 100)
            self.assertNotIn("allowed_user_ids", persisted)
            self.assertNotIn("banned_user_ids", persisted)

    def test_claim_requires_matching_code(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "acl.json"
            with patch.object(bot, "BOOTSTRAP_CODE", "correct-code"):
                store = bot.ACLStore(path)
                self.assertFalse(store.claim(100, "wrong-code"))
                self.assertTrue(store.claim(100, "correct-code"))
                self.assertFalse(store.claim(200, "correct-code"))

    @patch.object(bot, "DAILY_REPORT_HOUR", 22)
    def test_application_metadata_approval_and_daily_report_schedule(self):
        report_time = datetime(1970, 1, 3, bot.DAILY_REPORT_HOUR, tzinfo=bot.BOT_TIMEZONE).timestamp()
        next_report_time = datetime(1970, 1, 4, bot.DAILY_REPORT_HOUR, tzinfo=bot.BOT_TIMEZONE).timestamp()
        with tempfile.TemporaryDirectory() as temporary:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            store.observe({
                "id": 200,
                "username": "tester",
                "first_name": "Test",
                "last_name": "User",
            })
            self.assertEqual(store.request_access(200, now=100_000), "created")
            self.assertEqual(store.request_access(200, now=100_001), "pending")
            self.assertFalse(store.daily_report_due(now=report_time - 1))
            self.assertTrue(store.daily_report_due(now=report_time))
            self.assertEqual(store.pending()[0]["username"], "tester")
            store.mark_daily_report(now=report_time)
            self.assertFalse(store.daily_report_due(now=next_report_time - 1))
            self.assertTrue(store.daily_report_due(now=next_report_time))
            self.assertTrue(store.approve(200))
            self.assertTrue(store.is_allowed(200))

    def test_denied_user_can_apply_again_without_a_cooldown(self):
        with tempfile.TemporaryDirectory() as temporary:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            store.observe({"id": 200, "first_name": "Applicant"})
            self.assertEqual(store.request_access(200, now=100_000), "created")
            self.assertTrue(store.deny(200))
            self.assertEqual(store.request_access(200, now=100_001), "created")

    def test_auto_approve_defaults_off_persists_and_approves_applicants(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "acl.json"
            store = bot.ACLStore(path, 100)
            self.assertFalse(store.auto_approve_enabled)
            self.assertTrue(store.toggle_auto_approve(100))
            self.assertTrue(bot.ACLStore(path, 100).auto_approve_enabled)
            self.assertEqual(store.request_access(200, now=100_000), "auto_approved")
            self.assertEqual(store.quota(200), bot.DEFAULT_DAILY_LIMIT)
            self.assertEqual(store.pending(), [])
            store.ban(300)
            self.assertEqual(store.request_access(300, now=100_001), "banned")
            self.assertEqual(store.quota(300), -1)
            self.assertFalse(store.toggle_auto_approve(100))

    def test_auto_approve_clears_an_existing_pending_application(self):
        with tempfile.TemporaryDirectory() as temporary:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            self.assertEqual(store.request_access(200, now=100_000), "created")
            store.toggle_auto_approve(100)
            self.assertEqual(store.request_access(200, now=100_001), "auto_approved")
            self.assertTrue(store.is_allowed(200))
            self.assertEqual(store.pending(), [])

    def test_profile_is_refreshed_only_on_first_interaction_each_day(self):
        with tempfile.TemporaryDirectory() as temporary:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            self.assertTrue(store.observe(
                {"id": 200, "username": "old", "first_name": "Old"},
                now=100_000,
            ))
            self.assertFalse(store.observe(
                {"id": 200, "username": "new", "first_name": "New"},
                now=100_001,
            ))
            record = next(item for item in store.records() if item["user_id"] == 200)
            self.assertEqual(record["username"], "old")
            self.assertTrue(store.observe(
                {"id": 200, "username": "new", "first_name": "New"},
                now=186_400,
            ))
            record = next(item for item in store.records() if item["user_id"] == 200)
            self.assertEqual(record["username"], "new")

    def test_daily_limit_and_permanent_ban(self):
        with tempfile.TemporaryDirectory() as temporary:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            store.observe({"id": 200, "first_name": "Test"})
            store.add(200)
            store.set_quota(200, 2)
            self.assertEqual(store.consume(200, now=100_000), (True, 1, 2))
            self.assertEqual(store.consume(200, now=100_001), (True, 2, 2))
            self.assertEqual(store.consume(200, now=100_002), (False, 2, 2))
            store.ban(200)
            self.assertTrue(store.is_banned(200))
            self.assertFalse(store.is_allowed(200))
            self.assertEqual(store.request_access(200, now=200_000), "banned")
            store.unban(200)
            self.assertFalse(store.is_banned(200))

    def test_daily_usage_resets_at_configured_midnight(self):
        midnight = datetime(1970, 1, 3, tzinfo=bot.BOT_TIMEZONE).timestamp()
        with tempfile.TemporaryDirectory() as temporary:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            store.set_quota(200, 2)
            self.assertEqual(store.consume(200, now=midnight - 1), (True, 1, 2))
            self.assertEqual(store.consume(200, now=midnight), (True, 1, 2))
            self.assertEqual(store.usage_summary(bot.bot_date(midnight)), (1, 1))

    def test_configured_reset_hour_and_report_only_once_per_calendar_day(self):
        before = datetime(1970, 1, 3, 5, 59, tzinfo=bot.BOT_TIMEZONE).timestamp()
        reset = datetime(1970, 1, 3, 6, tzinfo=bot.BOT_TIMEZONE).timestamp()
        with patch.object(bot, "DAILY_RESET_HOUR", 6), patch.object(bot, "DAILY_REPORT_HOUR", 1), tempfile.TemporaryDirectory() as temporary:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            store.set_quota(200, 2)
            self.assertEqual(store.consume(200, now=before), (True, 1, 2))
            self.assertEqual(store.consume(200, now=reset), (True, 1, 2))
            self.assertTrue(store.daily_report_due(now=before))
            store.mark_daily_report(now=before)
            self.assertFalse(store.daily_report_due(now=reset))
            self.assertEqual(bot.bot_date(before), "1970-01-02")
            self.assertEqual(bot.bot_date(reset), "1970-01-03")

    @patch.object(bot, "DAILY_REPORT_HOUR", 22)
    def test_daily_report_is_sent_without_pending_requests(self):
        report_time = datetime(1970, 1, 3, bot.DAILY_REPORT_HOUR, tzinfo=bot.BOT_TIMEZONE).timestamp()
        with tempfile.TemporaryDirectory() as temporary:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            store.toggle_auto_approve(100)
            store.add(200)
            store.consume(200, now=report_time)
            api = MagicMock()
            service = bot.Bot(api, store)
            with patch.object(bot.time, "time", return_value=report_time):
                service.maybe_send_daily_report()
            text = api.send_message.call_args.args[1]
            self.assertIn(f"每日使用簡報（{bot.bot_date(report_time)}）", text)
            self.assertNotIn(bot.BOT_TIMEZONE_NAME, text)
            self.assertIn("活躍用戶：1", text)
            self.assertIn("用量：1", text)
            self.assertIn("待審批：0", text)
            self.assertIsNone(api.send_message.call_args.kwargs["reply_markup"])
            service.stop()

    def test_midnight_report_keeps_completed_day_after_new_usage_and_restart(self):
        boundary = datetime(2026, 10, 7, tzinfo=bot.timezone.utc).timestamp()
        for language in bot.PUBLIC_TEXT:
            with self.subTest(language=language), tempfile.TemporaryDirectory() as temporary, \
                 patch.object(bot, "BOT_TIMEZONE", bot.timezone.utc), \
                 patch.object(bot, "DAILY_RESET_HOUR", 0), patch.object(bot, "DAILY_REPORT_HOUR", 0):
                path = Path(temporary) / "acl.json"
                store = bot.ACLStore(path, 100)
                store.set_language(100, language)
                store.set_quota(200, 100)
                for _ in range(8):
                    store.consume(200, now=boundary - 1)
                store.consume(200, now=boundary + 1)
                reloaded = bot.ACLStore(path, 100)
                self.assertEqual(reloaded.usage_summary("2026-10-06"), (1, 8))
                self.assertEqual(reloaded.usage_summary("2026-10-07"), (1, 1))
                api = MagicMock()
                service = bot.Bot(api, reloaded)
                with patch.object(bot.time, "time", return_value=boundary + 30):
                    service.maybe_send_daily_report()
                    service.maybe_send_daily_report()
                api.send_message.assert_called_once()
                text = api.send_message.call_args.args[1]
                self.assertIn("2026-10-06", text.splitlines()[0])
                self.assertIn({"zh": "用量：8", "zh-cn": "用量：8", "en": "Usage: 8", "ja": "使用量：8"}[language], text)
                self.assertEqual(reloaded.quota(200), 100)
                self.assertEqual(reloaded.data["users"]["200"]["usage_count"], 1)
                service.stop()
                service.inline_executor.shutdown(wait=True)

    def test_report_migration_skips_incomplete_past_day_and_keeps_empty_days(self):
        boundary = datetime(2026, 10, 7, tzinfo=bot.timezone.utc).timestamp()
        with tempfile.TemporaryDirectory() as temporary, patch.object(bot, "BOT_TIMEZONE", bot.timezone.utc), \
             patch.object(bot, "DAILY_RESET_HOUR", 0), patch.object(bot, "DAILY_REPORT_HOUR", 0):
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            store.set_quota(200, 100)
            for _ in range(4):
                store.consume(200, now=boundary + 1)
            store.data["daily_usage"] = {}  # Old versions did not retain per-day totals.
            api = MagicMock()
            service = bot.Bot(api, store)
            with patch.object(bot.time, "time", return_value=boundary + 30):
                service.maybe_send_daily_report()
            api.send_message.assert_not_called()
            self.assertEqual(store.usage_summary("2026-10-07"), (1, 4))
            with patch.object(bot.time, "time", return_value=boundary + 86430):
                service.maybe_send_daily_report()
            self.assertIn("2026-10-07", api.send_message.call_args.args[1])
            self.assertIn("用量：4", api.send_message.call_args.args[1])
            with patch.object(bot.time, "time", return_value=boundary + 2 * 86400 + 30):
                service.maybe_send_daily_report()
            self.assertIn("2026-10-08", api.send_message.call_args.args[1])
            self.assertIn("用量：0", api.send_message.call_args.args[1])
            self.assertIsNone(api.send_message.call_args.kwargs["reply_markup"])
            service.stop()
            service.inline_executor.shutdown(wait=True)

    def test_daily_usage_history_is_bounded_and_export_does_not_include_it(self):
        first_day = datetime(2026, 10, 1, tzinfo=bot.timezone.utc).timestamp()
        with tempfile.TemporaryDirectory() as temporary, patch.object(bot, "BOT_TIMEZONE", bot.timezone.utc), patch.object(bot, "DAILY_RESET_HOUR", 0):
            path = Path(temporary) / "acl.json"
            store = bot.ACLStore(path, 100)
            for offset in range(40):
                store.consume(100, now=first_day + offset * 86400)
            self.assertEqual(set(store.data["daily_usage"]), {
                datetime.fromtimestamp(first_day + offset * 86400, bot.timezone.utc).strftime("%Y-%m-%d")
                for offset in range(10, 40)
            })
            self.assertNotIn("daily_usage", store.export_access())
            self.assertEqual(bot.ACLStore(path, 100).usage_summary("2026-11-09"), (1, 1))

    def test_daily_usage_history_rejects_invalid_dates_counts_and_unbounded_entries(self):
        invalid = [[], {"invalid": {"active": 0, "total": 0}}, {"2026-02-30": {"active": 0, "total": 0}},
                   {"2026-10-07": {"active": True, "total": 1}}, {"2026-10-07": {"active": 2, "total": 1}},
                   {"2026-10-07": {"active": 0, "total": -1}},
                   {f"2026-10-{day:02d}": {"active": 0, "total": 0} for day in range(1, 32)}]
        for history in invalid:
            with self.subTest(history=history), self.assertRaises(ValueError):
                bot.ACLStore.__new__(bot.ACLStore)._apply_state({"daily_usage": history}, 0)

    def test_usage_periods_deduplicate_users_and_survive_reload(self):
        first = datetime(2026, 10, 1, tzinfo=bot.timezone.utc).timestamp()
        with tempfile.TemporaryDirectory() as directory, patch.object(bot, "BOT_TIMEZONE", bot.timezone.utc), patch.object(bot, "DAILY_RESET_HOUR", 0):
            path = Path(directory) / "acl.json"
            store = bot.ACLStore(path, 100)
            store.set_quota(200, 100)
            store.set_quota(300, 100)
            for offset in range(40):
                store.consume(100, now=first + offset * 86400)
                if offset == 32:
                    store.consume(300, now=first + offset * 86400)
                if offset == 33:
                    store.consume(200, now=first + offset * 86400)
            with patch.object(bot, "bot_date", return_value="2026-11-09"):
                reloaded = bot.ACLStore(path, 100)
                self.assertEqual(reloaded.usage_period(7), (2, 8))
                self.assertEqual(reloaded.usage_period(30), (3, 32))
                reloaded.data["usage_history_since"] = "2026-10-01"
                reloaded._save()
                migrated = bot.ACLStore(path, 100)
                self.assertEqual(migrated.usage_period(7), (2, 8))
                self.assertEqual(migrated.usage_period(30), (3, 32))
                self.assertNotIn("usage_history_since", migrated.export_access())
            self.assertNotIn("usage_history_since", migrated.data)

    def test_report_at_custom_reset_hour_uses_completed_quota_day(self):
        zone = bot.timezone(bot.timedelta(hours=9))
        boundary = datetime(2026, 10, 7, 6, tzinfo=zone).timestamp()
        with tempfile.TemporaryDirectory() as temporary, patch.object(bot, "BOT_TIMEZONE", zone), \
             patch.object(bot, "DAILY_RESET_HOUR", 6), patch.object(bot, "DAILY_REPORT_HOUR", 6):
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            store.consume(100, now=boundary - 1)
            store.consume(100, now=boundary + 1)
            api = MagicMock()
            service = bot.Bot(api, store)
            with patch.object(bot.time, "time", return_value=boundary + 30):
                service.maybe_send_daily_report()
            self.assertIn("2026-10-06", api.send_message.call_args.args[1])
            self.assertEqual(store.usage_summary("2026-10-07"), (1, 1))
            service.stop()
            service.inline_executor.shutdown(wait=True)

    @patch.object(bot, "DAILY_REPORT_HOUR", 22)
    def test_daily_report_title_has_date_without_timezone_in_all_languages(self):
        for language in bot.PUBLIC_TEXT:
            with self.subTest(language=language), tempfile.TemporaryDirectory() as temporary:
                store = bot.ACLStore(Path(temporary) / "acl.json", 100)
                store.set_language(100, language)
                api = MagicMock()
                service = bot.Bot(api, store)
                service.maybe_send_daily_report(force=True)
                title = api.send_message.call_args.args[1].splitlines()[0]
                self.assertIn(bot.bot_date(), title)
                self.assertNotIn(bot.BOT_TIMEZONE_NAME, title)
                self.assertNotIn("Asia/Tokyo", title)
                service.stop()

    def test_owner_usage_is_counted_without_a_limit(self):
        with tempfile.TemporaryDirectory() as temporary:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            self.assertEqual(store.consume(100), (True, 1, 0))
            self.assertEqual(store.consume(100), (True, 2, 0))
            record = next(item for item in store.records() if item["user_id"] == 100)
            self.assertEqual(record["usage_count"], 2)

    def test_debug_mode_is_persistent_and_defaults_off(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "acl.json"
            store = bot.ACLStore(path, 100)
            self.assertFalse(store.debug_mode(100))
            self.assertTrue(store.toggle_debug_mode(100))
            self.assertTrue(bot.ACLStore(path, 100).debug_mode(100))
            self.assertFalse(store.toggle_debug_mode(100))

    def test_administrator_cannot_enable_implementation_details(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "acl.json"
            store = bot.ACLStore(path, 100)
            store.set_quota(200, None)
            self.assertTrue(store.is_admin(200))
            self.assertTrue(store.is_allowed(200))
            with self.assertRaises(ValueError):
                store.toggle_debug_mode(200)
            store.data["users"]["200"]["debug_mode"] = True
            self.assertFalse(store.debug_mode(200))
            self.assertFalse(store.debug_mode(100))


    def test_external_access_switch_is_persistent_and_defaults_on(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "acl.json"
            store = bot.ACLStore(path, 100)
            self.assertTrue(store.external_access_enabled)
            self.assertFalse(store.toggle_external_access(100))
            self.assertFalse(bot.ACLStore(path, 100).external_access_enabled)
            self.assertTrue(store.toggle_external_access(100))

    def test_ordinary_user_cookie_switch_is_persistent_and_defaults_on(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "acl.json"
            store = bot.ACLStore(path, 100)
            self.assertTrue(store.ordinary_user_cookies_enabled)
            self.assertFalse(store.toggle_ordinary_user_cookies(100))
            self.assertFalse(
                bot.ACLStore(path, 100).ordinary_user_cookies_enabled
            )
            self.assertTrue(store.toggle_ordinary_user_cookies(100))

    def test_global_switches_reject_non_owner_callers(self):
        with tempfile.TemporaryDirectory() as temporary:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            store.set_quota(200, None)
            for toggle in (
                store.toggle_external_access,
                store.toggle_ordinary_user_cookies,
                store.toggle_auto_approve,
            ):
                with self.assertRaises(ValueError):
                    toggle(200)

    def test_records_sort_ordinary_users_by_today_usage(self):
        with tempfile.TemporaryDirectory() as temporary:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            store.set_quota(200, 50)
            store.set_quota(201, 200)
            store.set_quota(202, None)
            store.set_quota(203, 100)
            store.set_quota(204, 0)
            store.set_quota(205, -1)
            store.consume(200)
            store.consume(200)
            store.consume(203)
            store.consume(201)

            self.assertEqual(
                [record["user_id"] for record in store.records()],
                [100, 202, 200, 201, 203, 204, 205],
            )
            with patch.object(bot, "bot_date", return_value="tomorrow"):
                self.assertEqual(
                    [record["user_id"] for record in store.records()],
                    [100, 202, 201, 203, 200, 204, 205],
                )

    def test_language_is_persistent_and_defaults_to_traditional_chinese(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "acl.json"
            store = bot.ACLStore(path, 100)
            self.assertEqual(store.language(200), "zh")
            store.set_language(200, "ja")
            self.assertEqual(bot.ACLStore(path, 100).language(200), "ja")
            with self.assertRaises(ValueError):
                store.set_language(200, "unsupported")

    def test_application_callback_queues_without_immediate_owner_notice(self):
        with tempfile.TemporaryDirectory() as temporary:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            api = MagicMock()
            service = bot.Bot(api, store)
            service.handle_callback({
                "id": "callback-1",
                "data": "apply",
                "from": {"id": 200, "first_name": "Applicant"},
                "message": {"chat": {"id": 200}},
            })
            self.assertEqual(len(store.pending()), 1)
            api.answer_callback.assert_called_once()
            api.send_message.assert_not_called()

    def test_application_callback_auto_approves_with_selected_language(self):
        with tempfile.TemporaryDirectory() as temporary:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            store.set_language(200, "ja")
            store.toggle_auto_approve(100)
            api = MagicMock()
            service = bot.Bot(api, store)
            service.handle_callback({
                "id": "callback-auto",
                "data": "apply",
                "from": {"id": 200, "first_name": "Applicant"},
                "message": {"message_id": 10, "chat": {"id": 200}},
            })
            self.assertEqual(store.quota(200), bot.DEFAULT_DAILY_LIMIT)
            api.answer_callback.assert_called_once_with(
                "callback-auto",
                bot.public_text("ja", "apply_auto_approved"),
                alert=True,
            )
            api.edit_message.assert_called_once_with(
                200,
                10,
                bot.public_text("ja", "start_allowed"),
                bot.start_keyboard("ja", False, True),
            )
            api.send_message.assert_not_called()


class CookieTests(unittest.TestCase):
    def test_accepts_netscape_x_cookie(self):
        content = (
            "# Netscape HTTP Cookie File\n"
            ".x.com\tTRUE\t/\tTRUE\t2147483647\tauth_token\tvalue\n"
        ).encode()
        parsed = bot.validate_cookie_file(content)
        self.assertIn("auth_token", parsed)

    def test_accepts_httponly_cookie(self):
        content = (
            "# Netscape HTTP Cookie File\n"
            "#HttpOnly_.twitter.com\tTRUE\t/\tTRUE\t2147483647\tct0\tvalue\n"
        ).encode()
        self.assertIn("twitter.com", bot.validate_cookie_file(content))

    def test_rejects_unrelated_cookie_file(self):
        content = (
            "# Netscape HTTP Cookie File\n"
            ".example.com\tTRUE\t/\tTRUE\t2147483647\tsession\tvalue\n"
        ).encode()
        with self.assertRaises(ValueError):
            bot.validate_cookie_file(content)

    def test_detects_expired_cookie_output(self):
        self.assertTrue(bot.cookies_look_invalid("ERROR: 401 Unauthorized"))
        self.assertTrue(bot.cookies_look_invalid("Please sign in to confirm"))
        self.assertFalse(bot.cookies_look_invalid("HTTP Error 404: Not Found"))

    def test_cookie_alert_is_limited_to_24_hours(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "cookie-alert.json"
            self.assertTrue(bot.cookie_alert_due(path, now=100_000))
            bot.record_cookie_alert(path, now=100_000)
            self.assertFalse(bot.cookie_alert_due(path, now=186_399))
            self.assertTrue(bot.cookie_alert_due(path, now=186_400))


class MenuCleanupTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.store = bot.ACLStore(self.root / "acl.json", 100)
        self.store.add(300)
        self.store.set_language(100, "zh")
        self.now = 1_000_000
        clock = patch.object(bot.time, "time", side_effect=lambda: self.now)
        clock.start()
        self.addCleanup(clock.stop)
        self.api = MagicMock()
        self.sent = 0
        self.received = 0

        def send(*_args, **_kwargs):
            self.sent += 1
            return {"message_id": 1000 + self.sent}

        self.api.send_message.side_effect = send
        self.service = self.make_service()

    def make_service(self):
        service = bot.Bot(self.api, self.store)
        # Run background deletions at once, in order.
        service.action_executor.shutdown()
        service.action_executor = MagicMock()
        service.action_executor.submit.side_effect = lambda function, *args: function(*args)
        self.addCleanup(service.inline_executor.shutdown)
        return service

    def message(self, text, user_id=100, chat_id=None, **fields):
        self.received += 1
        self.service.handle_update({"message": {
            "message_id": self.received, "from": {"id": user_id}, "chat": {"id": chat_id or user_id},
            **({"text": text} if text else {}), **fields,
        }})
        return self.received

    def press(self, data, menu_id, user_id=100, chat_id=None):
        self.service.handle_update({"callback_query": {
            "id": "press", "from": {"id": user_id}, "data": data,
            "message": {"message_id": menu_id, "chat": {"id": chat_id or user_id}},
        }})

    def deleted_after(self, seconds):
        """Advance the clock and return what one polling round deletes."""
        self.now += seconds
        self.api.delete_messages.reset_mock()
        self.service.close_idle_menus()
        return [call.args for call in self.api.delete_messages.call_args_list]

    def test_menu_and_its_command_go_together_after_ten_minutes(self):
        self.message("/start")
        self.message("/help", 300)
        self.message("/start", 400)
        self.assertEqual(self.deleted_after(300), [])
        self.message("/menu")  # A newer menu removes nothing early.
        self.assertEqual(self.deleted_after(299), [])
        self.assertEqual(self.deleted_after(1), [(100, [1, 1001]), (300, [2, 1002]), (400, [3, 1003])])
        self.assertEqual(self.deleted_after(299), [])
        self.assertEqual(self.deleted_after(1), [(100, [4, 1004])])
        self.assertEqual(self.deleted_after(10_000), [])
        self.assertEqual(self.service.menus.chats, {})

    def test_pressing_a_button_restarts_the_countdown(self):
        self.message("/menu")
        self.message("/menu")
        self.now += 599
        self.press("nav:users", 1001)
        self.assertEqual(self.deleted_after(1), [(100, [2, 1002])])
        self.assertEqual(self.deleted_after(598), [])
        self.assertEqual(self.deleted_after(1), [(100, [1, 1001])])

    def test_links_files_and_ordinary_text_are_never_deleted(self):
        self.message("https://x.com/user/status/1", 400)
        self.message("hello", 400)
        self.message("/start https://x.com/user/status/1", 400)
        self.message("", document={"file_id": "file", "file_size": 1})
        self.service.pending_user_searches.add(100)
        self.message("https://x.com/user/status/1")
        self.assertEqual(self.sent, 5)
        self.assertEqual(self.deleted_after(600), [
            (400, [1001]), (400, [1002]), (400, [1003]), (100, [1004]), (100, [1005]),
        ])

    def test_management_input_goes_with_the_menu_it_opens(self):
        self.message("/finduser")
        self.message("300")
        self.message("👤 用戶管理")
        self.assertEqual(self.deleted_after(600), [(100, [1, 1001]), (100, [2, 1002]), (100, [3, 1003])])

    def test_group_menus_notices_and_plain_replies_stay(self):
        self.message("/start", 300, -500)
        self.press("public:help", 1001, 300, -500)
        self.message("/id")
        self.message("not a post")
        with patch.object(self.store, "usage_summary", return_value=(0, 0)), \
                patch.object(bot, "DAILY_REPORT_HOUR", bot.DAILY_RESET_HOUR + 1):
            self.service._send_daily_report(force=True)
        with patch.object(bot, "cookie_alert_due", return_value=True), patch.object(bot, "record_cookie_alert"):
            self.service.notify_cookie_failure()
        self.assertEqual(self.sent, 5)
        self.press("nav:users", 1004)
        self.assertEqual(self.service.menus.chats, {})
        self.assertEqual(self.deleted_after(10_000), [])

    def test_a_closed_prompt_stops_waiting_for_input(self):
        self.message("/menu")
        self.message("/finduser")
        self.now += 300
        self.press("nav:users", 1001)
        self.service.pending_user_searches.add(100)
        # The unrelated /finduser menu closes first and leaves the input alone.
        self.assertEqual(self.deleted_after(300), [(100, [2, 1002])])
        self.assertIn(100, self.service.pending_user_searches)
        self.assertEqual(self.deleted_after(300), [(100, [1, 1001])])
        self.assertNotIn(100, self.service.pending_user_searches)

        # A prompt on a notice, which never closes, also keeps its input.
        self.message("/menu")
        self.press("nav:users", 5000)
        self.service.pending_user_searches.add(100)
        self.assertEqual(self.deleted_after(600), [(100, [3, 1003])])
        self.assertIn(100, self.service.pending_user_searches)

    def test_countdown_survives_a_restart(self):
        self.message("/start")
        self.service = self.make_service()
        self.assertEqual(self.deleted_after(599), [])
        self.assertEqual(self.deleted_after(1), [(100, [1, 1001])])

    def test_menus_recorded_by_the_previous_version_are_still_deleted(self):
        (self.root / "menus.json").write_text(json.dumps({"100": [[77, self.now]]}), encoding="utf-8")
        self.service = self.make_service()
        self.assertEqual(self.deleted_after(599), [])
        self.assertEqual(self.deleted_after(1), [(100, [77])])

    def test_temporary_failures_are_retried_and_final_ones_are_not(self):
        cases = (
            (RuntimeError("offline"), True),
            (bot.TelegramAPIError("deleteMessages", 429, "Too Many Requests"), True),
            (bot.TelegramAPIError("deleteMessages", 502, "Bad Gateway"), True),
            (bot.TelegramAPIError("deleteMessages", 400, "message can't be deleted"), False),
            (bot.TelegramAPIError("deleteMessages", 403, "bot was blocked by the user"), False),
        )
        for error, retried in cases:
            with self.subTest(error=str(error)), self.assertLogs(bot.LOG, "WARNING") as logs:
                bot.LOG.warning("start")
                command = self.message("/start")
                expected = [(100, [command, 1000 + self.sent])]
                self.api.delete_messages.side_effect = error
                self.assertEqual(self.deleted_after(600), expected)
                self.api.delete_messages.side_effect = None
                self.assertEqual(self.deleted_after(59), [])
                self.assertEqual(self.deleted_after(1), expected if retried else [])
                self.assertEqual(self.service.menus.chats, {})
                self.assertEqual(len(logs.output), 2 if retried else 1)

    def test_damaged_or_unwritable_history_never_blocks_a_menu(self):
        path = self.root / "menus.json"
        with patch.object(bot.LOG, "warning"):
            for content in ("", "{", "[]", '{"100": 1}', '{"100": [[1]]}', '{"100": [[true, 2]]}',
                            '{"100": [["1", 2, 3]]}', '{"x": [[1, 2, 3]]}', '{"100": [[1, -2, 3]]}'):
                with self.subTest(content=content):
                    path.write_text(content, encoding="utf-8")
                    self.assertEqual(bot.MenuHistory(path).chats, {})
            with patch.object(bot, "atomic_write_text", side_effect=OSError("disk full")):
                self.service.send_menu(100, "one", 1, {})
                self.assertEqual(self.deleted_after(600), [(100, [1001])])

    def test_shutdown_leaves_the_menu_for_the_next_start(self):
        self.message("/start")
        self.service.action_executor.submit.side_effect = RuntimeError("shut down")
        self.assertEqual(self.deleted_after(600), [])
        self.service = self.make_service()
        self.assertEqual(self.deleted_after(60), [(100, [1, 1001])])

    def test_button_on_a_removed_menu_explains_itself(self):
        self.api.edit_message.side_effect = bot.TelegramAPIError(
            "editMessageText", 400, "Bad Request: message to edit not found")
        self.service.pending_user_searches.add(100)
        self.press("nav:users", 5)
        self.api.answer_callback.assert_called_once_with("press", "這個選單已關閉，請重新開啟。", alert=True)
        self.assertNotIn(100, self.service.pending_user_searches)
        self.api.edit_message.side_effect = bot.TelegramAPIError("editMessageText", 400, "Bad Request: chat not found")
        with self.assertRaises(bot.TelegramAPIError):
            self.press("nav:users", 5)

    def test_delete_messages_uses_a_short_request_without_waiting_for_limits(self):
        api = bot.TelegramAPI("12345678:test-token-value-for-unit-tests")
        api.call = MagicMock(return_value=True)
        api.delete_messages(100, [9, 10])
        api.call.assert_called_once_with(
            "deleteMessages", {"chat_id": 100, "message_ids": "[9, 10]"}, timeout=(2, 5), retry_rate_limit=False)

    def test_polling_loop_closes_idle_menus(self):
        def poll(*_args, **_kwargs):
            self.service.stop()
            return []

        self.api.call.side_effect = poll
        with patch.object(self.service, "close_idle_menus") as close, patch.object(bot, "cleanup_stale_media"), \
                patch.object(bot, "atomic_write_text"), patch.object(bot, "load_update_offset", return_value=0), \
                patch.object(self.service, "runtime_control_tick", return_value=False), \
                patch.object(self.service, "maybe_send_daily_report"), \
                patch.object(self.service, "traffic"), patch.object(self.service, "traffic_worker"), \
                patch.object(self.service, "metadata_worker"), patch.object(self.service, "workers", []):
            self.service.start()
        close.assert_called_once_with()


class AccountCheckTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "acl.json"
        self.store = bot.ACLStore(self.path, 100)
        for user_id in (300, 400):
            self.store.add(user_id)
        self.now = 1_000_000
        self.ticks = 5_000
        for name, value in (("time", lambda: self.now), ("monotonic", lambda: self.ticks)):
            clock = patch.object(bot.time, name, side_effect=value)
            clock.start()
            self.addCleanup(clock.stop)
        self.deleted = {300}
        self.api = MagicMock()
        self.api.account_deleted.side_effect = lambda user_id: user_id in self.deleted
        self.service = self.make_service()

    def make_service(self):
        service = bot.Bot(self.api, self.store)
        service.stop_event = MagicMock()
        service.stop_event.wait.return_value = False
        self.addCleanup(service.inline_executor.shutdown)
        self.addCleanup(service.action_executor.shutdown)
        return service

    def check(self):
        """Run one polling round and return the accounts it looked up."""
        self.api.account_deleted.reset_mock()
        self.service.maybe_check_accounts()
        if self.service.account_worker is not None:
            self.service.account_worker.join(10)
        return [call.args[0] for call in self.api.account_deleted.call_args_list]

    def users(self):
        return set(json.loads(self.path.read_text(encoding="utf-8"))["users"])

    def test_deleted_accounts_go_at_startup_and_then_every_day(self):
        self.assertEqual(self.check(), [100, 300, 400])
        self.assertEqual(self.users(), {"100", "400"})
        self.deleted.add(400)
        self.now += bot.ACCOUNT_CHECK_SECONDS - 1
        self.assertEqual(self.check(), [])
        # A restart keeps the schedule.
        self.store = bot.ACLStore(self.path)
        self.service = self.make_service()
        self.assertEqual(self.check(), [])
        self.now += 1
        self.assertEqual(self.check(), [100, 400])
        self.assertEqual(self.users(), {"100"})

    def test_clock_moved_back_does_not_postpone_the_check(self):
        self.check()
        self.now -= 10 * bot.ACCOUNT_CHECK_SECONDS
        self.assertEqual(self.check(), [100, 400])

    def test_privileged_blocked_and_busy_users_are_kept(self):
        self.store.set_quota(500, None)
        self.store.set_quota(600, -1)
        self.store.add(700)
        self.assertTrue(self.store.consume(700, job=(700, 1, 700, "https://x.com/example/status/123"))[0])
        self.store.request_access(800)
        self.deleted = {300, 500, 600, 700, 800}
        self.assertEqual(self.check(), [100, 300, 400, 800])
        self.assertEqual(self.users(), {"100", "400", "500", "600", "700"})
        self.assertEqual(self.store.pending(), [])

    def add_initialized(self, user_id, seen, changed):
        """Ages are in seconds before the current test time."""
        self.store.remove(user_id)
        self.store.data["users"][str(user_id)].update(
            last_seen=self.now - seen, quota_updated_at=(self.now - changed) * 10**9)

    def test_initialized_users_go_after_a_week(self):
        week = bot.INITIALIZED_USER_SECONDS
        self.deleted = {506}
        self.add_initialized(501, week + 1, week + 1)
        self.add_initialized(502, week, week + 1)  # Came back in time.
        self.add_initialized(503, week + 1, week)  # Became initialized later.
        self.add_initialized(504, week + 1, week + 1)
        self.store.request_access(504)
        self.add_initialized(505, week + 1, week + 1)
        self.store.data["users"]["505"].pop("last_seen")
        self.add_initialized(506, week + 1, week + 1)
        for user_id, quota in ((600, -1), (700, None), (800, 1)):
            self.store.set_quota(user_id, quota)
            self.store.data["users"][str(user_id)].update(last_seen=1, quota_updated_at=1)
        with self.assertLogs(bot.LOG, level="INFO") as logs:
            self.check()
        self.assertEqual(self.users(), {"100", "300", "400", "502", "503", "504", "600", "700", "800"})
        self.assertIn("removed=1 expired=2", logs.output[0])

    def test_an_initialized_user_who_returns_during_the_check_is_kept(self):
        week = bot.INITIALIZED_USER_SECONDS
        self.add_initialized(501, week + 1, week + 1)

        def look_up(user_id):
            if user_id == 501:
                self.store.observe({"id": 501, "first_name": "A"})
            return False

        self.api.account_deleted.side_effect = look_up
        self.check()
        self.assertIn("501", self.users())

    def test_a_removed_initialized_user_can_start_again(self):
        week = bot.INITIALIZED_USER_SECONDS
        self.add_initialized(501, week + 1, week + 1)
        self.check()
        self.assertNotIn("501", self.users())
        self.store.observe({"id": 501, "first_name": "A"})
        self.assertEqual(self.store.quota(501), 0)
        self.assertEqual(self.store.data["users"]["501"]["last_seen"], self.now)

    def test_a_user_promoted_during_the_check_is_kept(self):
        def look_up(user_id):
            if user_id == 400:
                self.store.set_quota(300, None)
            return user_id == 300

        self.api.account_deleted.side_effect = look_up
        self.check()
        self.assertEqual(self.users(), {"100", "300", "400"})

    def test_any_failed_lookup_removes_nobody_and_waits_an_hour(self):
        def look_up(user_id):
            if user_id == 400:
                raise RuntimeError("Telegram getChat request failed")
            return user_id == 300

        self.api.account_deleted.side_effect = look_up
        with self.assertLogs(bot.LOG, level="WARNING"):
            self.assertEqual(self.check(), [100, 300, 400])
        self.assertEqual(self.users(), {"100", "300", "400"})
        self.api.account_deleted.side_effect = lambda user_id: user_id == 300
        self.ticks += bot.ACCOUNT_CHECK_RETRY_SECONDS - 1
        self.assertEqual(self.check(), [])
        self.ticks += 1
        self.assertEqual(self.check(), [100, 300, 400])
        self.assertEqual(self.users(), {"100", "400"})

    def test_a_nameless_owner_means_the_answers_cannot_be_trusted(self):
        self.deleted = {100, 300, 400}
        with self.assertLogs(bot.LOG, level="WARNING"):
            self.assertEqual(self.check(), [100])
        self.assertEqual(self.users(), {"100", "300", "400"})

    def test_stopping_ends_the_check_without_removing_anyone(self):
        self.service.stop_event.wait.return_value = True
        self.assertEqual(self.check(), [100])
        self.assertEqual(self.users(), {"100", "300", "400"})
        self.assertTrue(self.store.account_check_due())

    def test_listing_users_is_not_disturbed_by_a_removal(self):
        listing = iter(self.store.data["users"].items())
        next(listing)
        self.check()
        self.assertEqual(len(list(listing)), 2)

    def test_only_an_empty_name_counts_as_deleted(self):
        api = bot.TelegramAPI("12345678:test-token-value-for-unit-tests")
        cases = (
            ({"id": 300, "type": "private", "first_name": ""}, True),
            ({"id": 300, "type": "private", "first_name": "", "photo": {}}, True),
            ({"id": 300, "type": "private", "first_name": "A"}, False),
            ({"id": 300, "type": "private", "first_name": "", "username": "a"}, False),
            ({"id": 300, "type": "private", "first_name": "", "last_name": "A"}, False),
            ({"id": 300, "type": "private"}, False),
            ({"id": 300, "type": "group", "first_name": ""}, False),
            (True, False),
        )
        for chat, expected in cases:
            with self.subTest(chat=chat):
                api.call = MagicMock(return_value=chat)
                self.assertIs(api.account_deleted(300), expected)
                api.call.assert_called_once_with("getChat", {"chat_id": 300}, timeout=(5, 10))

    def test_unreachable_accounts_are_kept_and_other_failures_stop_the_check(self):
        api = bot.TelegramAPI("12345678:test-token-value-for-unit-tests")
        for status in (400, 403):
            api.call = MagicMock(side_effect=bot.TelegramAPIError("getChat", status, "Bad Request: chat not found"))
            self.assertIs(api.account_deleted(300), False)
        for error in (bot.TelegramAPIError("getChat", 429), bot.TelegramAPIError("getChat", 401), RuntimeError("cut")):
            api.call = MagicMock(side_effect=error)
            with self.assertRaises(RuntimeError):
                api.account_deleted(300)

    def test_invalid_check_time_is_rejected(self):
        for value in (-1, True, "1", 1.5):
            state = json.loads(self.path.read_text(encoding="utf-8"))
            state["last_account_check"] = value
            with self.subTest(value=value), self.assertRaises(ValueError):
                self.store._apply_state(state, 0)

    def test_polling_loop_checks_accounts(self):
        def poll(*_args, **_kwargs):
            self.service.stop_event.is_set.return_value = True
            return []

        self.service.stop_event.is_set.return_value = False
        self.api.call.side_effect = poll
        with patch.object(self.service, "maybe_check_accounts") as check, patch.object(bot, "cleanup_stale_media"), \
                patch.object(bot, "atomic_write_text"), patch.object(bot, "load_update_offset", return_value=0), \
                patch.object(self.service, "runtime_control_tick", return_value=False), \
                patch.object(self.service, "maybe_send_daily_report"), \
                patch.object(self.service, "traffic"), patch.object(self.service, "traffic_worker"), \
                patch.object(self.service, "metadata_worker"), patch.object(self.service, "workers", []):
            self.service.start()
        check.assert_called_once_with()


class MenuTests(unittest.TestCase):
    def test_back_buttons_are_brief_localized_and_keep_their_destinations(self):
        for language in bot.PUBLIC_TEXT:
            with self.subTest(language=language), bot.language_scope(language):
                menus = (
                    (bot.user_menu_keyboard(True), "nav:main"),
                    (bot.user_menu_keyboard(False), "nav:main"),
                    (bot.cookie_menu_keyboard(), "nav:advanced"),
                    (bot.pending_keyboard([{"user_id": 300, "requested_at": 1}]), "nav:users"),
                    (bot.users_page_keyboard(1, 40), "nav:users"),
                    (bot.searched_user_keyboard({"user_id": 100}, 100), "nav:users"),
                    (bot.searched_user_keyboard({"user_id": 300}, 100, False), "nav:users"),
                    (bot.quota_choices_keyboard(300), "nav:users"),
                    (bot.quota_management_keyboard(100), "nav:usercontrols"),
                    (bot.user_controls_keyboard(True, False), "nav:users"),
                    (bot.usage_overview_keyboard(), "nav:users"),
                    (bot.status_keyboard(True), "nav:main"),
                    (bot.status_keyboard(False), "nav:main"),
                    (bot.advanced_status_keyboard(False), "nav:status"),
                    (bot.advanced_status_keyboard(False, False), "nav:status"),
                )
                expected = bot.public_text(language, "back")
                for menu, destination in menus:
                    back = menu["inline_keyboard"][-1][-1]
                    self.assertEqual(back, {"text": expected, "callback_data": destination})

    def test_status_counts_are_separate_and_advanced_pages_do_not_repeat_statistics(self):
        for language in bot.PUBLIC_TEXT:
            with self.subTest(language=language), tempfile.TemporaryDirectory() as directory, bot.language_scope(language):
                store = bot.ACLStore(Path(directory) / "acl.json", 100)
                store.set_language(100, language)
                store.add(200)
                api = MagicMock()
                service = bot.Bot(api, store)
                status = service.system_status_text(100)
                self.assertNotIn(bot.BOT_TIMEZONE_NAME, status)
                self.assertNotIn("00:00", status)
                self.assertNotIn("22:00", status)
                for label in ("處理佇列", "Queue:", "待機列", "处理队列"):
                    self.assertNotIn(label, status)
                formatted = bot.admin_text("status_users").format(
                    total=2, ordinary=1, administrators=0, initialized=0, pending=0,
                    banned=0, active_today=0, interactions=0, exhausted=0,
                )
                expected_today = {
                    "zh": ["今日活躍：0", "今日用量：0", "已達額度：0"],
                    "zh-cn": ["今日活跃：0", "今日用量：0", "已达额度：0"],
                    "en": ["Active today: 0", "Usage today: 0", "At quota: 0"],
                    "ja": ["本日の利用者：0", "本日の使用量：0", "上限到達：0"],
                }[language]
                overview_lines = service.usage_overview_text(100).splitlines()
                expected_periods = [line for days in (7, 30) for line in bot.admin_text("usage_period").format(
                    days=days, active=0, total=0).splitlines()]
                self.assertEqual(overview_lines[:9], [bot.admin_text("usage_overview"), *expected_today, *expected_periods, ""])
                self.assertEqual(overview_lines[9:], formatted.splitlines()[4:])
                counts = [line for line in formatted.splitlines() if "：" in line or ": " in line]
                self.assertEqual(len(counts), 9)
                for line in counts:
                    self.assertIn(line, service.usage_overview_text(100).splitlines())
                    self.assertNotIn(line, status.splitlines())
                    self.assertNotIn("｜", line)
                    self.assertNotIn(" | ", line)
                for detail in ("Cookies", bot.admin_text("access_switch"), bot.admin_text("auto_approve"), bot.admin_text("implementation")):
                    self.assertNotIn(detail, status)
                for action in ("nav:advanced", "debugtoggle:0", "externaltoggle:0", "autoapprovetoggle:0", "nav:cookies", "nav:cookiehelp", "nav:usercontrols", "nav:quotamanagement", "nav:defaultquota", "nav:bulkquota"):
                    api.reset_mock()
                    service.handle_callback({
                        "id": "page", "data": action, "from": {"id": 100},
                        "message": {"message_id": 1, "chat": {"id": 100}},
                    })
                    text = api.edit_message.call_args.args[2]
                    for line in counts:
                        self.assertNotIn(line, text)
                    if action in {"nav:advanced", "debugtoggle:0"}:
                        self.assertEqual(text, bot.admin_text("advanced"))
                        self.assertIn("nav:status", str(api.edit_message.call_args.args[3]))
                    elif action in {"nav:usercontrols", "externaltoggle:0", "autoapprovetoggle:0"}:
                        self.assertEqual(text, bot.admin_text("user_controls"))
                        self.assertIn("nav:users", str(api.edit_message.call_args.args[3]))
                service.handle_callback({
                    "id": "back", "data": "nav:status", "from": {"id": 100},
                    "message": {"message_id": 1, "chat": {"id": 100}},
                })
                for line in counts:
                    self.assertNotIn(line, api.edit_message.call_args.args[2].splitlines())
                service.handle_callback({"id": "overview", "data": "nav:usageoverview", "from": {"id": 100},
                                         "message": {"message_id": 1, "chat": {"id": 100}}})
                for line in counts:
                    self.assertIn(line, api.edit_message.call_args.args[2].splitlines())
                service.stop()
                service.inline_executor.shutdown(wait=True)

    @patch.object(bot, "DAILY_REPORT_HOUR", 22)
    def test_usage_labels_and_chinese_user_terms_are_consistent_in_four_languages(self):
        for language, usage_label, old_label in (("zh-cn", "用量", "处理次数"), ("zh", "用量", "處理次數"), ("ja", "使用量", "処理回数"), ("en", "Usage", "Processed")):
            with self.subTest(language=language), tempfile.TemporaryDirectory() as temporary, bot.language_scope(language):
                store = bot.ACLStore(Path(temporary) / "acl.json", 100)
                store.set_language(100, language)
                store.add(200)
                store.consume(200)
                api = MagicMock()
                service = bot.Bot(api, store)
                service.maybe_send_daily_report(force=True)
                report = api.send_message.call_args.args[1]
                overview = service.usage_overview_text(100)
                page = service.users_page(store.records(), 0)[0]
                card = service.user_search_result(200, 100)[0]
                for text in (report, overview, card):
                    self.assertIn(usage_label, text)
                    self.assertNotIn(old_label, text)
                    self.assertNotIn("使用者", text)
                self.assertIn("1/50", page)
                self.assertNotIn(old_label, page)
                self.assertNotIn("使用者", page)
                service.stop()
        self.assertTrue(all("使用者" not in values[0] for values in bot.ADMIN_TEXT.values()))

    def test_user_management_overview_and_owner_controls_are_role_aware_in_four_languages(self):
        for language in bot.PUBLIC_TEXT:
            with self.subTest(language=language), tempfile.TemporaryDirectory() as temporary, bot.language_scope(language):
                store = bot.ACLStore(Path(temporary) / "acl.json", 100)
                store.set_quota(200, None)
                store.set_quota(300, 50)
                api = MagicMock()
                service = bot.Bot(api, store)
                for actor in (100, 200, 300):
                    store.set_language(actor, language)
                    store.observe({"id": actor})
                before = json.dumps(store.data, sort_keys=True)
                for actor in (100, 200):
                    for command in ("/usermenu", "/finduser"):
                        service.handle_update({"message": {"message_id": 1, "from": {"id": actor},
                                                           "chat": {"id": actor}, "text": command}})
                        self.assertEqual(api.send_message.call_args.args[3], bot.user_menu_keyboard(actor == 100))
                    service.handle_callback({"id": "users", "data": "nav:users", "from": {"id": actor},
                                             "message": {"message_id": 1, "chat": {"id": actor}}})
                    rows = api.edit_message.call_args.args[3]["inline_keyboard"]
                    self.assertEqual([button["callback_data"] for button in rows[1]], ["nav:finduser", "nav:usercontrols"] if actor == 100 else ["nav:finduser"])
                    self.assertEqual("nav:usercontrols" in str(rows), actor == 100)
                    self.assertEqual(len(rows), 3)
                    self.assertEqual([button["callback_data"] for button in rows[2]], ["nav:usageoverview", "nav:main"])
                    self.assertEqual(service.pending_page([], 0, actor == 100)[1], bot.user_menu_keyboard(actor == 100))
                    for _ in range(2):
                        service.handle_callback({"id": "overview", "data": "nav:usageoverview", "from": {"id": actor},
                                                 "message": {"message_id": 1, "chat": {"id": actor}}})
                        self.assertEqual(api.edit_message.call_args.args[2], service.usage_overview_text(actor))
                        self.assertEqual(api.edit_message.call_args.args[3], bot.usage_overview_keyboard())
                for actor, chat_id, error in ((300, 300, "admin_only"), (100, -100, "private_only")):
                    api.reset_mock()
                    service.handle_callback({"id": "overview", "data": "nav:usageoverview", "from": {"id": actor},
                                             "message": {"message_id": 1, "chat": {"id": chat_id}}})
                    api.edit_message.assert_not_called()
                    self.assertEqual(api.answer_callback.call_args.args[1], bot.admin_text(error))
                self.assertEqual(json.dumps(store.data, sort_keys=True), before)
                service.stop()
                service.inline_executor.shutdown(wait=True)

    def test_system_status_uses_only_runtime_and_bot_traffic_information(self):
        for language in bot.PUBLIC_TEXT:
            with self.subTest(language=language), tempfile.TemporaryDirectory() as temporary, bot.language_scope(language):
                store = bot.ACLStore(Path(temporary) / "acl.json", 100)
                store.set_language(100, language)
                service = bot.Bot(MagicMock(), store)
                with patch.object(store, "records", side_effect=AssertionError("status must not enumerate users")), \
                     patch.object(bot.shutil, "disk_usage", side_effect=AssertionError("status must not inspect disk")), \
                     patch.object(service.traffic, "sample"), \
                     patch.object(service.traffic, "totals", return_value=(5 * 1024 ** 2, 1024 ** 3, 86400)):
                    text = service.system_status_text(100)
                    self.assertIn(bot.admin_text("status_technical").format(version=bot.APP_VERSION, received="5.0 MiB", sent="1.0 GiB"), text)
                    self.assertNotIn(str(bot.STATE_DIR), text)
                with patch.object(service.traffic, "sample"), patch.object(service.traffic, "totals", return_value=(None, None, 0)):
                    self.assertIn(bot.admin_text("unavailable"), service.system_status_text(100))
                with patch.object(service.traffic, "sample"), patch.object(service.traffic, "totals", return_value=(10, 20, 180)):
                    self.assertIn(bot.admin_text("traffic_partial").format(duration=bot.format_duration(180)), service.system_status_text(100))
                for is_owner in (True, False):
                    keyboard = bot.status_keyboard(is_owner)
                    self.assertNotIn("statusrefresh:", str(keyboard))
                    self.assertNotIn(bot.admin_text("refresh"), str(keyboard))
                    self.assertEqual("nav:advanced" in str(keyboard), is_owner)
                service.stop()
                service.inline_executor.shutdown(wait=True)

    def test_service_traffic_counts_only_this_active_bot_unit(self):
        def response(**changes):
            fields = {"MainPID": str(os.getpid()), "ActiveState": "active", "IPAccounting": "yes",
                      "IPIngressBytes": "1048576", "IPEgressBytes": "2097152", **changes}
            return MagicMock(returncode=0, stdout="\n".join(f"{key}={value}" for key, value in fields.items()))
        with patch.object(bot.subprocess, "run", return_value=response()) as run:
            self.assertEqual(bot.service_traffic(), (1048576, 2097152))
            arguments = run.call_args.args[0]
            self.assertIn(f"{bot.APP_NAME}.service", arguments)
            self.assertIn("--property=MainPID,ActiveState,IPAccounting,IPIngressBytes,IPEgressBytes", arguments)
            self.assertEqual(run.call_args.kwargs["timeout"], 2)
            self.assertIs(run.call_args.kwargs["stderr"], bot.subprocess.DEVNULL)
            self.assertNotIn("shell", run.call_args.kwargs)
        for changes in ({"MainPID": "0"}, {"MainPID": str(os.getpid() + 1)}, {"ActiveState": "inactive"}, {"IPAccounting": "no"}):
            with self.subTest(changes=changes), patch.object(bot.subprocess, "run", return_value=response(**changes)):
                self.assertEqual(bot.service_traffic(), (None, None))
        with patch.object(bot.subprocess, "run", return_value=response(IPIngressBytes="0", IPEgressBytes="0")):
            self.assertEqual(bot.service_traffic(), (0, 0))
        with patch.object(bot.subprocess, "run", return_value=response(ActiveState="deactivating")):
            self.assertEqual(bot.service_traffic(), (1048576, 2097152))
        for value in ("", "[no data]", "infinity", "-1", "1.5", "９９", str((1 << 64) - 1), "9" * 21):
            with self.subTest(value=value), patch.object(bot.subprocess, "run", return_value=response(IPIngressBytes=value)):
                self.assertEqual(bot.service_traffic(), (None, 2097152))
        for error in (FileNotFoundError(), PermissionError(), bot.subprocess.TimeoutExpired("systemctl", 2), UnicodeError()):
            with self.subTest(error=type(error).__name__), patch.object(bot.subprocess, "run", side_effect=error):
                self.assertEqual(bot.service_traffic(), (None, None))
        for result in (MagicMock(returncode=1, stdout=""), MagicMock(returncode=0, stdout="")):
            with patch.object(bot.subprocess, "run", return_value=result):
                self.assertEqual(bot.service_traffic(), (None, None))
        self.assertIn("IPAccounting=yes", Path(bot.__file__).with_name("x-tweet-telegram-bot.service").read_text())

    def test_traffic_byte_units_and_unavailable_are_localized(self):
        for value, expected in ((0, "0 B"), (1023, "1023 B"), (1024, "1.0 KiB"),
                                (5 * 1024 ** 2, "5.0 MiB"), (1024 ** 3, "1.0 GiB"), (1024 ** 6, "1.0 EiB")):
            self.assertEqual(bot.format_traffic_bytes(value), expected)
        for language in bot.PUBLIC_TEXT:
            with bot.language_scope(language):
                self.assertEqual(bot.format_traffic_bytes(None), bot.admin_text("unavailable"))

    def test_owner_default_limit_flow_is_localized_confirmed_and_cancellable(self):
        for language in ("zh-cn", "zh", "en", "ja"):
            with self.subTest(language=language), tempfile.TemporaryDirectory() as temporary, bot.language_scope(language):
                self.assertTrue(bot.quota_management_keyboard(50)["inline_keyboard"][0][0]["text"].startswith("🎯 "))
                store = bot.ACLStore(Path(temporary) / "acl.json", 100)
                store.set_language(100, language)
                store.add(200)
                api = MagicMock()
                service = bot.Bot(api, store)
                def callback(data, chat_id=100):
                    service.handle_callback({"id": data, "data": data, "from": {"id": 100},
                                             "message": {"message_id": 1, "chat": {"id": chat_id}}})
                def message(text):
                    service.handle_update({"message": {"message_id": 2, "from": {"id": 100},
                                                       "chat": {"id": 100}, "text": text}})
                callback("nav:defaultquota")
                self.assertEqual(api.edit_message.call_args.args[2], bot.admin_text("default_limit_prompt").format(limit=50))
                for invalid in ("0", "-1", "100001", "1.5", "hello"):
                    message(invalid)
                    self.assertEqual(api.send_message.call_args.args[1], bot.admin_text("default_limit_range"))
                    self.assertEqual(store.quota(200), 50)
                message("100")
                self.assertEqual(api.send_message.call_args.args[1], bot.admin_text("default_limit_confirm").format(limit=100))
                self.assertEqual(store.quota(200), 50)
                callback("defaultquota:101")
                self.assertEqual(store.quota(200), 50)
                callback("defaultquota:100", -100)
                self.assertEqual(store.quota(200), 50)
                callback("nav:advanced")
                callback("defaultquota:100")
                self.assertEqual(store.quota(200), 50)
                callback("nav:defaultquota")
                message("100")
                callback("defaultquota:100")
                self.assertEqual(store.default_daily_limit, 100)
                self.assertEqual(store.quota(200), 50)
                self.assertEqual(api.edit_message.call_args.args[2], bot.admin_text("default_limit_changed").format(limit=100))
                self.assertIn("nav:defaultquota", str(api.edit_message.call_args.args[3]))
                self.assertIn("quota:200:100", str(service.user_search_result(200, 100)[1]))
                callback("defaultquota:100")
                api.answer_callback.assert_called_with("defaultquota:100", bot.admin_text("invalid_action"), alert=True)
                callback("nav:defaultquota")
                message("/start")
                self.assertNotIn(100, service.pending_default_quotas)
                service.stop()

    def test_quota_management_and_bulk_flow_are_localized_confirmed_and_cancellable(self):
        for language in bot.PUBLIC_TEXT:
            with self.subTest(language=language), tempfile.TemporaryDirectory() as temporary, bot.language_scope(language):
                store = bot.ACLStore(Path(temporary) / "acl.json", 100)
                store.set_language(100, language)
                for user_id, quota in ((200, 50), (201, 50), (202, 1500)):
                    store.set_quota(user_id, quota)
                store.consume(200)
                api = MagicMock()
                service = bot.Bot(api, store)
                def callback(data, chat_id=100):
                    service.handle_callback({"id": data, "data": data, "from": {"id": 100},
                                             "message": {"message_id": 1, "chat": {"id": chat_id}}})
                def message(text):
                    service.handle_update({"message": {"message_id": 2, "from": {"id": 100},
                                                       "chat": {"id": 100}, "text": text}})
                callback("nav:advanced")
                self.assertEqual([row[0]["callback_data"] for row in api.edit_message.call_args.args[3]["inline_keyboard"]],
                                 ["nav:cookies", "debugtoggle:0", "nav:status"])
                callback("nav:usercontrols")
                self.assertEqual(api.edit_message.call_args.args[2], bot.admin_text("user_controls"))
                self.assertEqual([row[0]["callback_data"] for row in api.edit_message.call_args.args[3]["inline_keyboard"]],
                                 ["externaltoggle:0", "autoapprovetoggle:0", "nav:quotamanagement", "nav:users"])
                callback("nav:quotamanagement")
                self.assertEqual(api.edit_message.call_args.args[2], bot.admin_text("quota_management"))
                self.assertEqual([row[0]["callback_data"] for row in api.edit_message.call_args.args[3]["inline_keyboard"]],
                                 ["nav:defaultquota", "nav:bulkquota", "nav:usercontrols"])
                callback("nav:bulkquota")
                self.assertEqual(api.edit_message.call_args.args[2], bot.admin_text("bulk_quota_prompt"))
                for invalid in ("50", "50 50", "0 100", "50 -1", "50 100001", "1.5 100", "５０ 100"):
                    message(invalid)
                    self.assertEqual(api.send_message.call_args.args[1], bot.admin_text("bulk_quota_range"))
                    self.assertEqual(store.quota(200), 50)
                message("50 100")
                self.assertEqual(api.send_message.call_args.args[1], bot.admin_text("bulk_quota_confirm").format(source=50, target=100, count=2))
                for invalid in ("bulkquota:50:101", "bulkquota:50", "bulkquota:50:100:extra"):
                    callback(invalid)
                    self.assertTrue(api.answer_callback.call_args.kwargs["alert"])
                    self.assertEqual(store.quota(200), 50)
                callback("bulkquota:50:100", -100)
                self.assertEqual(store.quota(200), 50)
                callback("nav:quotamanagement")
                callback("bulkquota:50:100")
                self.assertEqual(store.quota(200), 50)
                callback("nav:bulkquota")
                message("50 100")
                callback("bulkquota:50:100")
                self.assertEqual([store.quota(user_id) for user_id in (200, 201, 202)], [100, 100, 1500])
                self.assertEqual(store.default_daily_limit, 50)
                self.assertEqual(store.data["users"]["200"]["usage_count"], 1)
                self.assertEqual(api.edit_message.call_args.args[2], bot.admin_text("bulk_quota_changed").format(source=50, target=100, count=2))
                self.assertNotIn(100, service.pending_bulk_quotas)
                store.add(900)
                self.assertEqual(store.quota(900), 50)
                callback("bulkquota:50:100")
                self.assertTrue(api.answer_callback.call_args.kwargs["alert"])
                callback("nav:bulkquota")
                message("55 100")
                self.assertEqual(api.send_message.call_args.args[1], bot.admin_text("no_filtered_users"))
                self.assertNotIn(100, service.pending_bulk_quotas)
                service.stop()
                service.inline_executor.shutdown(wait=True)

    def test_bulk_confirmation_rejects_changed_preview_and_invalid_replacement_input(self):
        for language in bot.PUBLIC_TEXT:
            with self.subTest(language=language), tempfile.TemporaryDirectory() as temporary, bot.language_scope(language):
                store = bot.ACLStore(Path(temporary) / "acl.json", 100)
                store.set_language(100, language)
                store.set_quota(200, 50)
                store.set_quota(201, 50)
                api = MagicMock()
                service = bot.Bot(api, store)
                def callback(data):
                    service.handle_callback({"id": data, "data": data, "from": {"id": 100},
                                             "message": {"message_id": 1, "chat": {"id": 100}}})
                def message(text):
                    service.handle_update({"message": {"message_id": 2, "from": {"id": 100},
                                                       "chat": {"id": 100}, "text": text}})
                callback("nav:bulkquota")
                message("50 100")
                store.set_quota(200, 75)
                before = store.path.read_bytes()
                callback("bulkquota:50:100")
                self.assertEqual(store.path.read_bytes(), before)
                self.assertEqual(api.edit_message.call_args.args[2], bot.admin_text("bulk_quota_stale"))
                callback("nav:bulkquota")
                message("50 100")
                message("bad input")
                callback("bulkquota:50:100")
                self.assertEqual(store.quota(201), 50)
                self.assertTrue(api.answer_callback.call_args.kwargs["alert"])
                service.stop()
                service.inline_executor.shutdown(wait=True)

    def test_start_keyboard_localizes_access_and_language_selection(self):
        keyboard = bot.start_keyboard("ja", False, False)["inline_keyboard"]
        self.assertEqual(keyboard[0][0]["text"], "利用を申請")
        self.assertEqual(
            [button["callback_data"] for button in keyboard[1]],
            ["public:language", "public:help"],
        )
        self.assertEqual(keyboard[1][0]["text"], "🌐 Language")
        self.assertEqual(
            bot.public_text("zh", "start_allowed"),
            "請傳送有效的 X/Twitter 單篇貼文網址。",
        )
        self.assertIn("利用設定", bot.public_text("ja", "help_allowed"))
        for language in bot.PUBLIC_TEXT:
            guide = bot.public_text(language, "help_allowed")
            self.assertEqual(len(guide.splitlines()), 4)
            self.assertIn(bot.BOT_MENTION, guide)
            self.assertNotIn("50 MB", guide)
            for detail in ("/id", "引用", "quoted", "未壓縮", "未压缩", "uncompressed", "インライン"):
                self.assertNotIn(detail, guide)
        expected_menus = {
            "zh-cn": ["🌐 Language", "ℹ️ 使用设置"],
            "zh": ["🌐 Language", "ℹ️ 使用設定"],
            "en": ["🌐 Language", "ℹ️ Usage settings"],
            "ja": ["🌐 Language", "ℹ️ 利用設定"],
        }
        for language in ("zh-cn", "zh", "en", "ja"):
            menu = bot.start_keyboard(language, False, True)["inline_keyboard"][0]
            self.assertEqual(
                [button["text"] for button in menu], expected_menus[language]
            )
            self.assertTrue(bot.public_help_text(language).startswith(bot.public_text(language, "help_allowed")))
            public_copy = " ".join((
                bot.public_text(language, "start_allowed"),
                bot.public_text(language, "help_allowed"),
                bot.public_text(language, "approved", limit=50),
                bot.public_text(language, "quota", used=50, limit=50),
            ))
            self.assertNotIn("50 次", public_copy)
            self.assertNotIn("daily limit", public_copy.lower())
            self.assertNotIn("1日上限", public_copy)
            self.assertNotIn("00:00", public_copy)

    def test_regular_user_document_feedback_preserves_localized_guide_and_reaction(self):
        with tempfile.TemporaryDirectory() as temporary:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            store.set_quota(200, 50)
            api = MagicMock()
            service = bot.Bot(api, store)
            for language, allowed in ((language, allowed) for language in ("zh-cn", "zh", "en", "ja")
                                     for allowed in (True, False)):
                store.set_quota(200, 50 if allowed else 0)
                store.set_language(200, language)
                api.reset_mock()
                service.handle_update({"message": {
                    "message_id": 10,
                    "from": {"id": 200, "first_name": "User"},
                    "chat": {"id": 200},
                    "document": {"file_id": "not-a-cookie"},
                }})
                api.send_message.assert_called_once_with(200, bot.public_text(language, "url_only"),
                                                         10, bot.start_keyboard(language, False, allowed))
                api.set_reaction.assert_called_once_with(200, 10, "🤔")

    def test_authorized_regular_user_hidden_command_shows_localized_guide(self):
        with tempfile.TemporaryDirectory() as temporary:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            store.set_quota(200, 50)
            store.set_language(200, "ja")
            api = MagicMock()
            service = bot.Bot(api, store)
            service.handle_update({"message": {
                "message_id": 10,
                "from": {"id": 200, "first_name": "User"},
                "chat": {"id": 200},
                "text": "/help",
            }})
            self.assertEqual(
                api.send_message.call_args.args[1],
                bot.public_help_text("ja"),
            )
            self.assertEqual(api.send_message.call_args.kwargs["parse_mode"], "HTML")

    def test_public_help_and_language_navigation_are_shared_by_all_users(self):
        with tempfile.TemporaryDirectory() as temporary:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            api = MagicMock()
            service = bot.Bot(api, store)
            callback = {
                "id": "public-help",
                "data": "public:help",
                "from": {"id": 200, "first_name": "Applicant"},
                "message": {"message_id": 10, "chat": {"id": 200}},
            }

            service.handle_callback(callback)
            help_call = api.edit_message.call_args
            self.assertEqual(help_call.args[2], bot.public_help_text("zh"))
            self.assertEqual(help_call.kwargs["parse_mode"], "HTML")

            api.reset_mock()
            service.handle_callback({
                **callback,
                "id": "public-language",
                "data": "public:language",
            })
            language_keyboard = api.edit_message.call_args.args[3]["inline_keyboard"]
            self.assertEqual(
                [[button["callback_data"] for button in row] for row in language_keyboard[:2]],
                [["lang:zh-cn", "lang:zh"], ["lang:en", "lang:ja"]],
            )
            self.assertEqual(
                language_keyboard[-1][0]["callback_data"], "public:main"
            )

    def test_administrator_start_keyboard_has_a_language_menu(self):
        keyboard = bot.start_keyboard("zh", True, True)["inline_keyboard"]
        callbacks = {
            button["callback_data"]
            for row in keyboard
            for button in row
        }
        self.assertIn("public:language", callbacks)
        self.assertEqual(keyboard, bot.owner_keyboard()["inline_keyboard"])


    def test_language_callback_persists_and_edits_start_message(self):
        with tempfile.TemporaryDirectory() as temporary:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            api = MagicMock()
            service = bot.Bot(api, store)
            service.handle_callback({
                "id": "callback-language",
                "data": "lang:en",
                "from": {"id": 200, "first_name": "Applicant"},
                "message": {"message_id": 77, "chat": {"id": 200}},
            })

            self.assertEqual(store.language(200), "en")
            edited = api.edit_message.call_args.args
            self.assertEqual(edited[:2], (200, 77))
            self.assertIn("does not have access", edited[2])
            api.answer_callback.assert_called_once_with(
                "callback-language", "Language changed to English."
            )

    def test_owner_menu_uses_two_levels(self):
        main = bot.owner_keyboard()["inline_keyboard"]
        users = bot.user_menu_keyboard()["inline_keyboard"]
        cookies = bot.cookie_menu_keyboard()["inline_keyboard"]

        self.assertEqual(
            [[button["callback_data"] for button in row] for row in main],
            [
                ["nav:users", "nav:status"],
                ["public:language", "nav:help"],
            ],
        )
        self.assertIn("nav:userlist", str(users))
        self.assertIn("nav:requests", str(users))
        self.assertIn("nav:finduser", str(users))
        self.assertIn("權限修改", str(users))
        self.assertIn("nav:cookieupload", str(cookies))
        self.assertIn("nav:cookiehelp", str(cookies))
        self.assertIn("ordinarycookiestoggle:0", str(cookies))
        self.assertEqual(users[-1][1]["callback_data"], "nav:main")
        self.assertEqual(cookies[-1][0]["callback_data"], "nav:advanced")

    def test_user_and_request_lists_paginate_by_twenty(self):
        records = [
            {"user_id": 1000 + index, "first_name": f"User {index}", "requested_at": float(index + 1)}
            for index in range(45)
        ]
        pending = bot.pending_keyboard(records, 1)["inline_keyboard"]
        action_rows = pending[:-3]
        batch_action = pending[-3]
        navigation = pending[-2]

        self.assertEqual(len(action_rows), 20)
        self.assertTrue(all("ban:" not in str(row) for row in action_rows))
        self.assertEqual(batch_action[0]["callback_data"], f"approvepage:1:{bot.pending_page_fingerprint(records, 1)}")
        self.assertEqual(
            [button["callback_data"] for button in navigation],
            ["requestspage:0", "noop:0", "requestspage:2"],
        )
        user_navigation = bot.users_page_keyboard(1, 45)["inline_keyboard"][-2]
        self.assertEqual(
            [button["callback_data"] for button in user_navigation],
            ["userspage:0:all", "noop:0", "userspage:2:all"],
        )

    def test_user_list_copies_id_and_shows_fraction_language_and_name_without_status(self):
        with tempfile.TemporaryDirectory() as temporary:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            store.observe({
                "id": 200,
                "first_name": "Example",
                "username": "example_user",
            })
            store.set_quota(200, 50)
            service = bot.Bot(MagicMock(), store)
            text, keyboard, _ = service.users_page(store.records(), 0)
            user_line = next(line for line in text.splitlines() if "<code>200</code>" in line)
            self.assertEqual(
                user_line,
                '<code>200</code>｜0/50｜CNT｜<a href="https://t.me/example_user">Example</a>',
            )
            self.assertNotIn("@example_user", user_line)
            self.assertNotIn("狀態", text.splitlines()[1])
            self.assertEqual(len(keyboard["inline_keyboard"]), 4)
            self.assertEqual([len(row) for row in keyboard["inline_keyboard"]], [3, 3, 1, 1])

    def test_user_list_copies_id_when_username_is_missing(self):
        records = [{
            "user_id": 9876543210123456,
            "first_name": "ABCDEFGHIJ",
            "quota": 50,
        }]
        with tempfile.TemporaryDirectory() as temporary:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            service = bot.Bot(MagicMock(), store)
            text, _, _ = service.users_page(records, 0)
        self.assertIn(
            "<code>9876543210123456</code>｜0/50｜CNT｜ABCDEFGHIJ",
            text,
        )
        self.assertNotIn("https://t.me/", text)

    def test_user_details_use_profile_refreshed_on_next_day(self):
        with tempfile.TemporaryDirectory() as temporary:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            store.observe({
                "id": 200,
                "first_name": "Old Name",
                "username": "old_user",
            }, now=100_000)
            store.set_quota(200, 50)
            store.observe({
                "id": 200,
                "first_name": "New Name",
                "username": "new_user",
            }, now=186_400)
            service = bot.Bot(MagicMock(), store)
            text, _ = service.user_search_result(200, 100)
            self.assertIn(
                'New Name (<a href="https://t.me/new_user">@new_user</a>)',
                text,
            )
            self.assertNotIn('https://t.me/old_user', text)
            self.assertEqual(store.data["users"]["200"]["profile_checked_date"], bot.bot_date(186_400))
            page = service.users_page(store.records(), 0)[0]
            self.assertIn('<code>200</code>｜0/50｜CNT｜<a href="https://t.me/new_user">New Name</a>', page)
            self.assertNotIn("https://t.me/old_user", page)

    def test_user_label_without_name_does_not_repeat_user_id(self):
        record = {"user_id": 987654321, "quota": 0}
        with tempfile.TemporaryDirectory() as temporary:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            service = bot.Bot(MagicMock(), store)
            text, _, _ = service.users_page([record], 0, "initialized")
        user_line = text.splitlines()[-1]
        self.assertNotIn("（未提供名稱）", user_line)
        self.assertTrue(user_line.endswith("｜0/0｜CNT｜—"))
        self.assertEqual(user_line.count("987654321"), 1)

    def test_user_details_escape_names_and_reject_invalid_username_links(self):
        record = {
            "user_id": 200,
            "first_name": "<b>Not markup</b>",
            "username": "invalid/name",
            "quota": 50,
        }
        with tempfile.TemporaryDirectory() as temporary:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            store.data["users"]["200"] = record
            service = bot.Bot(MagicMock(), store)
            text, _ = service.user_search_result(200, 100)
            self.assertIn("&lt;b&gt;Not markup&lt;/b&gt;", text)
            self.assertNotIn("https://t.me/", text)
            self.assertNotIn("https://t.me/", service.users_page([record], 0)[0])
            record["username"] = "valid_user"
            linked_text, _ = service.user_search_result(200, 100)
            self.assertIn('<a href="https://t.me/valid_user">@valid_user</a>', linked_text)

    def test_user_details_keep_full_long_names_on_one_line(self):
        with tempfile.TemporaryDirectory() as temporary:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            store.observe({
                "id": 200,
                "first_name": "♣ 闇猫\n・ヴィクトリカ・ド・ブロワ ♣",
                "username": "example_long_username",
            })
            store.set_quota(200, 50)
            service = bot.Bot(MagicMock(), store)
            text, _ = service.user_search_result(200, 100)
            self.assertTrue(text.startswith('♣ 闇猫 ・ヴィクトリカ・ド・ブロワ ♣ (<a href="https://t.me/example_long_username">@example_long_username</a>)\n'))
            self.assertNotIn("…", text)

    def test_user_list_language_codes_and_fraction_in_four_languages(self):
        for language, code in bot.LANGUAGE_CODES.items():
            with self.subTest(language=language), tempfile.TemporaryDirectory() as temporary, bot.language_scope(language):
                store = bot.ACLStore(Path(temporary) / "acl.json", 100)
                store.set_quota(200, 100)
                store.set_language(200, language)
                store.observe({"id": 200, "first_name": "Example", "username": "example_user"})
                for _ in range(8):
                    store.consume(200)
                service = bot.Bot(MagicMock(), store)
                text, _, _ = service.users_page(store.records(), 0)
                self.assertIn(f'<code>200</code>｜8/100｜{code}｜<a href="https://t.me/example_user">Example</a>', text)
                self.assertIn('<code>100</code>', text)
                self.assertIn('0/∞', service.users_page(store.records(), 0, "admin")[0])
                self.assertEqual(len(text.splitlines()[-1].split("｜")), 4)
                service.stop()
                service.inline_executor.shutdown(wait=True)

    def test_user_list_default_role_filters_are_disjoint_and_keep_usage_sorting(self):
        with tempfile.TemporaryDirectory() as temporary:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            for user_id, quota in ((101, None), (200, 50), (201, 100), (202, 100), (203, 0), (204, 0), (205, -1)):
                store.set_quota(user_id, quota)
            store.request_access(204)
            for user_id, count in ((200, 1), (201, 3), (202, 8)):
                for _ in range(count):
                    store.consume(user_id)
            service = bot.Bot(MagicMock(), store)
            expected = {"all": {100, 101, 200, 201, 202, 203, 204, 205}, "admin": {100, 101},
                        "ordinary": {200, 201, 202}, "initialized": {203}, "pending": {204}, "blocked": {205}}
            import re
            for role in bot.USER_ROLE_FILTERS:
                text, keyboard, _ = service.users_page(store.records(), 0, role)
                ids = {int(value) for value in re.findall(r"<code>(\d+)</code>", text)}
                self.assertEqual(ids, expected[role])
                selected = [button for row in keyboard["inline_keyboard"][:2] for button in row if button["text"].startswith("✅ ")]
                self.assertEqual([button["callback_data"] for button in selected], [f"userspage:0:{role}"])
            text = service.users_page(store.records(), 0)[0]
            self.assertEqual({int(value) for value in re.findall(r"<code>(\d+)</code>", text)}, expected["all"])
            ordinary_text = service.users_page(store.records(), 0, "ordinary")[0]
            self.assertEqual(re.findall(r"<code>(\d+)</code>", ordinary_text), ["202", "201", "200"])
            self.assertNotIn("狀態", text.splitlines()[1])
            service.stop()
            service.inline_executor.shutdown(wait=True)

    def test_user_filter_pagination_preserves_role_and_clamps_filtered_pages(self):
        with tempfile.TemporaryDirectory() as temporary:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            for user_id in range(200, 225):
                store.set_quota(user_id, None)
            for user_id in range(300, 341):
                store.set_quota(user_id, 50)
            api = MagicMock()
            service = bot.Bot(api, store)
            text, keyboard, page = service.users_page(store.records(), 99, "admin")
            self.assertEqual(page, 1)
            self.assertIn("第 2/2 頁，共 26 位", text)
            self.assertEqual(keyboard["inline_keyboard"][-2][0]["callback_data"], "userspage:0:admin")
            for action, expected_role in (("userspage:1:ordinary", "ordinary"), ("userspage:0:admin", "admin"), ("userspage:0:owner", "admin"), ("userspage:0", "all")):
                api.reset_mock()
                service.handle_callback({"id": "callback", "data": action, "from": {"id": 100},
                                         "message": {"message_id": 1, "chat": {"id": 100}}})
                self.assertEqual(api.edit_message.call_args.kwargs["parse_mode"], "HTML")
                keyboard = api.edit_message.call_args.args[3]
                selected = [button["callback_data"] for row in keyboard["inline_keyboard"][:2]
                            for button in row if button["text"].startswith("✅ ")]
                self.assertEqual(selected, [f"userspage:0:{expected_role}"])
            for invalid in ("userspage:0:unknown", "userspage:0:ordinary:owner", "userspage:-1:ordinary"):
                api.reset_mock()
                service.handle_callback({"id": "callback", "data": invalid, "from": {"id": 100},
                                         "message": {"message_id": 1, "chat": {"id": 100}}})
                api.edit_message.assert_not_called()
                self.assertTrue(api.answer_callback.call_args.kwargs["alert"])
            service.stop()
            service.inline_executor.shutdown(wait=True)

    def test_user_list_command_and_menu_default_to_all_users_for_admins(self):
        with tempfile.TemporaryDirectory() as temporary:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            store.set_quota(101, None)
            store.set_quota(200, 100)
            store.set_quota(300, 0)
            api = MagicMock()
            service = bot.Bot(api, store)
            for user_id in (100, 101):
                api.reset_mock()
                service.handle_update({"message": {"message_id": 1, "from": {"id": user_id},
                                                   "chat": {"id": user_id}, "text": "/users"}})
                command_page = api.send_message.call_args.args[1]
                api.reset_mock()
                service.handle_callback({"id": "callback", "data": "nav:userlist", "from": {"id": user_id},
                                         "message": {"message_id": 1, "chat": {"id": user_id}}})
                menu_page = api.edit_message.call_args.args[2]
                for text in (command_page, menu_page):
                    self.assertIn("<code>200</code>", text)
                    for included in (100, 101, 300):
                        self.assertIn(f"<code>{included}</code>", text)
            service.stop()
            service.inline_executor.shutdown(wait=True)

    def test_user_filters_localize_empty_lists_and_reset_page_in_four_languages(self):
        for language in bot.PUBLIC_TEXT:
            with self.subTest(language=language), tempfile.TemporaryDirectory() as temporary, bot.language_scope(language):
                store = bot.ACLStore(Path(temporary) / "acl.json", 100)
                service = bot.Bot(MagicMock(), store)
                text, keyboard, page = service.users_page(store.records(), 99, "blocked")
                self.assertEqual(page, 0)
                self.assertIn(bot.admin_text("no_filtered_users"), text)
                self.assertEqual(keyboard["inline_keyboard"][-2], [{"text": "1/1", "callback_data": "noop:0"}])
                buttons = [button for row in keyboard["inline_keyboard"][:2] for button in row]
                self.assertEqual([button["callback_data"] for button in buttons], [f"userspage:0:{role}" for role in bot.USER_ROLE_FILTERS])
                for role, button in zip(bot.USER_ROLE_FILTERS, buttons):
                    self.assertEqual(button["text"], ("✅ " if role == "blocked" else "") + bot.admin_text(role))
                    self.assertLessEqual(len(button["callback_data"].encode()), 64)
                service.stop()
                service.inline_executor.shutdown(wait=True)

    def test_user_filters_remain_private_admin_only_and_do_not_change_state(self):
        with tempfile.TemporaryDirectory() as temporary:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            for user_id, quota in ((101, None), (200, 75)):
                store.set_quota(user_id, quota)
            for user_id in (100, 101, 200):
                store.observe({"id": user_id})
            before = json.dumps(store.data, sort_keys=True)
            api = MagicMock()
            service = bot.Bot(api, store)
            for user_id, chat_id, permitted in ((100, 100, True), (101, 101, True), (200, 200, False), (101, -500, False)):
                api.reset_mock()
                service.handle_callback({"id": "callback", "data": "userspage:0:owner", "from": {"id": user_id},
                                         "message": {"message_id": 1, "chat": {"id": chat_id}}})
                self.assertEqual(api.edit_message.called, permitted)
                self.assertEqual(json.dumps(store.data, sort_keys=True), before)
            service.stop()
            service.inline_executor.shutdown(wait=True)

    def test_user_list_names_have_bounded_width_and_details_keep_full_escaped_name(self):
        cases = {"ABCDEFGHIJ": "ABCDEFGHIJ", "ABCDEFGHIJK": "ABCDEFGH…", "中文測試名字": "中文測試…",
                 "AB.CDEFGHI": "AB.CDEF…", "": "—"}
        for name, expected in cases.items():
            with self.subTest(name=name):
                self.assertEqual(bot.user_name({"first_name": name}, bot.USER_LIST_NAME_WIDTH), expected)
        with tempfile.TemporaryDirectory() as temporary:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            store.observe({"id": 200, "first_name": "<b>Not markup</b>\nvery long name", "username": "example_user"})
            store.set_quota(200, 100)
            service = bot.Bot(MagicMock(), store)
            row = service.users_page(store.records(), 0)[0].splitlines()[-1]
            self.assertIn("&lt;b&gt;", row)
            self.assertNotIn("<b>", row)
            self.assertEqual(len(row.split("｜")), 4)
            name = bot.html.unescape(bot.re.sub(r"<[^>]+>", "", row.split("｜")[-1]))
            width = sum(1 if char.isascii() and (char.isalnum() or char == " ") else 2 for char in name)
            self.assertLessEqual(width, bot.USER_LIST_NAME_WIDTH)
            details = service.user_search_result(200, 100)[0]
            self.assertIn("&lt;b&gt;Not markup&lt;/b&gt; very long name", details)
            self.assertIn('<a href="https://t.me/example_user">@example_user</a>', details)
            service.stop()
            service.inline_executor.shutdown(wait=True)

    def test_user_detail_sends_and_all_edit_paths_use_html(self):
        for language in bot.PUBLIC_TEXT:
            with self.subTest(language=language), tempfile.TemporaryDirectory() as temporary, bot.language_scope(language):
                store = bot.ACLStore(Path(temporary) / "acl.json", 100)
                store.set_language(100, language)
                store.observe({"id": 200, "first_name": "Full <Name>", "last_name": "Surname", "username": "example_user"})
                store.set_quota(200, 100)
                api = MagicMock()
                service = bot.Bot(api, store)
                service.send_user_search_result(100, 1, 200, 100)
                self.assertEqual(api.send_message.call_args.kwargs["parse_mode"], "HTML")
                self.assertIn('Full &lt;Name&gt; Surname (<a href="https://t.me/example_user">@example_user</a>)', api.send_message.call_args.args[1])
                for action in ("findresult:200", "quota:200:100", "confirmquota:200:100", "createuser:200:100"):
                    api.reset_mock()
                    service.handle_callback({"id": "callback", "data": action, "from": {"id": 100},
                                             "message": {"message_id": 1, "chat": {"id": 100}}})
                    self.assertEqual(api.edit_message.call_args.kwargs["parse_mode"], "HTML")
                    self.assertIn('<a href="https://t.me/example_user">@example_user</a>', api.edit_message.call_args.args[2])
                service.stop()
                service.inline_executor.shutdown(wait=True)

    def test_batch_approval_only_approves_the_selected_page(self):
        with tempfile.TemporaryDirectory() as temporary:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            for user_id in range(200, 225):
                store.observe({"id": user_id, "first_name": f"User {user_id}"})
                store.request_access(user_id, now=100_000 + user_id)
            api = MagicMock()
            service = bot.Bot(api, store)
            service.handle_callback({
                "id": "callback-batch-approve",
                "data": bot.pending_keyboard(store.pending())["inline_keyboard"][-3][0]["callback_data"],
                "from": {"id": 100, "first_name": "Owner"},
                "message": {"message_id": 77, "chat": {"id": 100}},
            })

            self.assertEqual(len(store.pending()), 5)
            self.assertTrue(all(store.is_allowed(user_id) for user_id in range(200, 220)))
            self.assertFalse(any(store.is_allowed(user_id) for user_id in range(220, 225)))
            api.answer_callback.assert_called_with(
                "callback-batch-approve", "已通過 20 筆申請。"
            )

    def test_denied_application_does_not_notify_the_applicant(self):
        with tempfile.TemporaryDirectory() as temporary:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            store.observe({"id": 200, "first_name": "Applicant"})
            store.request_access(200)
            api = MagicMock()
            service = bot.Bot(api, store)
            service.handle_callback({
                "id": "callback-deny",
                "data": bot.pending_keyboard(store.pending())["inline_keyboard"][0][1]["callback_data"],
                "from": {"id": 100, "first_name": "Owner"},
                "message": {"message_id": 77, "chat": {"id": 100}},
            })

            self.assertFalse(store.pending())
            self.assertFalse(any(
                call.args and call.args[0] == 200
                for call in api.send_message.call_args_list
            ))

    def test_inline_navigation_edits_existing_message_without_sending_one(self):
        with tempfile.TemporaryDirectory() as temporary:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            api = MagicMock()
            service = bot.Bot(api, store)
            service.handle_callback({
                "id": "callback-menu",
                "data": "nav:users",
                "from": {"id": 100, "first_name": "Owner"},
                "message": {"message_id": 77, "chat": {"id": 100}},
            })

            api.edit_message.assert_called_once_with(
                100, 77, "用戶管理", bot.user_menu_keyboard(True)
            )
            api.send_message.assert_not_called()

            api.reset_mock()
            service.handle_callback({
                "id": "callback-advanced",
                "data": "nav:advanced",
                "from": {"id": 100, "first_name": "Owner"},
                "message": {"message_id": 77, "chat": {"id": 100}},
            })
            advanced_keyboard = str(api.edit_message.call_args.args[3])
            self.assertIn("nav:cookies", advanced_keyboard)
            self.assertNotIn("ordinarycookiestoggle:0", advanced_keyboard)
            api.send_message.assert_not_called()

    def test_quota_and_permission_are_one_search_result_action(self):
        allowed = bot.searched_user_keyboard(
            {"user_id": 200, "allowed": True}, 100, allow_admin=True
        )["inline_keyboard"]
        banned = bot.searched_user_keyboard(
            {"user_id": 200, "banned": True}, 100
        )["inline_keyboard"]

        self.assertIn("quota:200:50", str(allowed))
        self.assertIn("quota:200:unlimited", str(allowed))
        self.assertIn("quota:200:50", str(banned))
        self.assertNotIn("quotamenu:200", str(allowed))
        self.assertNotIn("ban:200", str(allowed))
        self.assertEqual(allowed[-1][0]["callback_data"], "nav:users")

    def test_unified_quota_menu_only_contains_role_presets(self):
        keyboard = bot.quota_choices_keyboard(200)["inline_keyboard"]
        serialized = str(keyboard)
        self.assertEqual(
            [button["callback_data"] for button in keyboard[0]],
            ["quota:200:50", "quota:200:blocked", "quota:200:0"],
        )
        self.assertEqual(
            [button["callback_data"] for button in keyboard[1]],
            ["quota:200:unlimited"],
        )
        for callback in (
            "quota:200:blocked",
            "quota:200:0",
            "quota:200:50",
            "quota:200:unlimited",
        ):
            self.assertIn(callback, serialized)
        self.assertNotIn("quota:200:100", serialized)
        self.assertNotIn("quota:200:200", serialized)

    def test_usage_overview_and_system_status_show_their_own_fields(self):
        with tempfile.TemporaryDirectory() as temporary:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            store.observe({"id": 200, "first_name": "Allowed"})
            store.add(200)
            store.set_quota(200, 1)
            store.consume(200)
            store.observe({"id": 300, "first_name": "Pending"})
            store.request_access(300)
            api = MagicMock()
            service = bot.Bot(api, store)
            service.worker.is_alive = MagicMock(return_value=True)

            status = service.system_status_text(100)

            self.assertIn("服務：正常", status)
            overview = service.usage_overview_text(100)
            for line in ("普通：1", "待審批：1", "今日用量：1", "已達額度：1"):
                self.assertIn(line, overview)
                self.assertNotIn(line, status)
            self.assertEqual(
                bot.status_keyboard()["inline_keyboard"][0][0]["callback_data"],
                "nav:advanced",
            )
            self.assertEqual(
                bot.status_keyboard()["inline_keyboard"][0][0]["text"],
                "⚙️ 高級選項",
            )
            self.assertNotIn("nav:advanced", str(bot.status_keyboard(False)))
            advanced = bot.advanced_status_keyboard(False)["inline_keyboard"]
            self.assertEqual(
                advanced[0][0]["text"],
                "🍪 Cookies 管理",
            )
            self.assertEqual(
                advanced[1][0]["text"],
                "🐞 實現方式：關閉",
            )
            self.assertNotIn("nav:usercontrols", str(advanced))
            self.assertEqual(bot.user_menu_keyboard(True)["inline_keyboard"][1][1]["text"], "🎛️ 用戶控制")
            controls = bot.user_controls_keyboard(True, False)["inline_keyboard"]
            self.assertEqual(
                controls[0][0]["text"],
                "🌐 使用開關：開放",
            )
            self.assertEqual(
                controls[1][0]["text"],
                "✅ 自動通過：關閉",
            )
            self.assertEqual(controls[2][0]["text"], "🎯 額度管理")
            cookies = bot.cookie_menu_keyboard(True)["inline_keyboard"]
            self.assertEqual(
                cookies[1][0]["text"], "🍪 Cookies 使用：開啟"
            )
            self.assertNotIn("Cookies", status)
            self.assertNotIn("自動通過", status)
            self.assertNotIn("管理模式", status)

            admin_advanced = bot.advanced_status_keyboard(
                False, can_configure=False
            )["inline_keyboard"]
            self.assertEqual(len(admin_advanced), 1)
            self.assertEqual(
                admin_advanced[0][0]["callback_data"], "nav:status"
            )

            service.handle_callback({
                "id": "owner-auto-approve-toggle",
                "data": "autoapprovetoggle:0",
                "from": {"id": 100, "first_name": "Owner"},
                "message": {"message_id": 11, "chat": {"id": 100}},
            })
            self.assertTrue(store.auto_approve_enabled)
            self.assertIn(
                "✅ 自動通過：開啟",
                str(api.edit_message.call_args.args[3]),
            )
            api.answer_callback.assert_called_with(
                "owner-auto-approve-toggle", "自動通過已開啟。"
            )

            service.handle_callback({
                "id": "owner-cookie-toggle",
                "data": "ordinarycookiestoggle:0",
                "from": {"id": 100, "first_name": "Owner"},
                "message": {"message_id": 12, "chat": {"id": 100}},
            })
            self.assertFalse(store.ordinary_user_cookies_enabled)
            self.assertIn(
                "Cookies 使用：關閉",
                str(api.edit_message.call_args.args[3]),
            )
            api.answer_callback.assert_called_with(
                "owner-cookie-toggle", "Cookies 開關已關閉。"
            )
            self.assertEqual(
                api.edit_message.call_args.args[2], "Cookies 管理"
            )

    def test_administrator_cannot_open_advanced_settings_or_toggle_implementation(self):
        with tempfile.TemporaryDirectory() as temporary:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            store.set_quota(200, None)
            api = MagicMock()
            service = bot.Bot(api, store)
            for language, implementation in (("zh-cn", "实现方式"), ("zh", "實現方式"), ("ja", "実装方法"), ("en", "Implementation details")):
                store.set_language(200, language)
                with bot.language_scope(language):
                    for data in ("nav:advanced", "debugtoggle:0", "nav:usercontrols", "nav:quotamanagement", "nav:defaultquota", "nav:bulkquota", "defaultquota:100", "bulkquota:50:100"):
                        with self.subTest(language=language, data=data):
                            api.reset_mock()
                            service.handle_callback({
                                "id": data, "data": data,
                                "from": {"id": 200},
                                "message": {"message_id": 1, "chat": {"id": 200}},
                            })
                            api.answer_callback.assert_called_once_with(
                                data, bot.admin_text("advanced_owner_only" if data in {"nav:advanced", "debugtoggle:0"} else "user_controls_owner_only"), alert=True
                            )
                            api.edit_message.assert_not_called()
                    self.assertNotIn(implementation, service.system_status_text(200))
            self.assertFalse(store.debug_mode(200))
            service.handle_owner_command(200, 2, 200, "/status", "")
            self.assertNotIn("nav:advanced", str(api.send_message.call_args.args[3]))
            service.stop()

    def test_external_access_pause_blocks_users_but_not_owner(self):
        with tempfile.TemporaryDirectory() as temporary:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            store.add(200)
            self.assertFalse(store.toggle_external_access(100))
            api = MagicMock()
            service = bot.Bot(api, store)
            service.handle_update({
                "message": {
                    "message_id": 10,
                    "from": {"id": 200, "first_name": "User"},
                    "chat": {"id": 200},
                    "text": "https://x.com/example/status/123",
                }
            })
            api.send_message.assert_called_once_with(
                200,
                bot.public_text("zh", "service_paused"),
                10,
            )
            self.assertTrue(service.jobs.empty())

            api.reset_mock()
            service.handle_update({
                "message": {
                    "message_id": 11,
                    "from": {"id": 100, "first_name": "Owner"},
                    "chat": {"id": 100},
                    "text": "https://x.com/example/status/124",
                }
            })
            api.send_message.assert_not_called()
            self.assertEqual(service.jobs.qsize(), 1)



    def test_external_pause_is_only_reported_for_valid_user_urls(self):
        with tempfile.TemporaryDirectory() as temporary:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            store.add(200)
            store.toggle_external_access(100)
            api = MagicMock()
            service = bot.Bot(api, store)

            service.handle_update({
                "message": {
                    "message_id": 10,
                    "from": {"id": 200, "first_name": "User"},
                    "chat": {"id": 200},
                    "text": "/start",
                }
            })
            self.assertEqual(
                api.send_message.call_args.args[1],
                bot.public_text("zh", "start_allowed"),
            )

            api.reset_mock()
            service.handle_update({
                "message": {
                    "message_id": 11,
                    "from": {"id": 200, "first_name": "User"},
                    "chat": {"id": 200},
                    "text": "hello",
                }
            })
            api.send_message.assert_called_once_with(200, bot.public_text("zh", "url_only"), 11)
            api.set_reaction.assert_called_once_with(200, 11, "🤔")

            api.reset_mock()
            service.handle_callback({
                "id": "language-paused",
                "data": "lang:en",
                "from": {"id": 200, "first_name": "User"},
                "message": {"message_id": 12, "chat": {"id": 200}},
            })
            self.assertEqual(
                api.edit_message.call_args.args[2],
                bot.public_text("en", "start_allowed"),
            )

    def test_owner_numeric_lookup_requires_confirmation_for_unknown_user(self):
        with tempfile.TemporaryDirectory() as temporary:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            api = MagicMock()
            service = bot.Bot(api, store)
            service.handle_update({
                "message": {
                    "message_id": 10,
                    "from": {"id": 100, "first_name": "Owner"},
                    "chat": {"id": 100},
                    "text": "987654321",
                }
            })

            self.assertFalse(store.has_user(987654321))
            self.assertIn("確認", api.send_message.call_args.args[1])
            self.assertIn("createuser:987654321:50", str(api.send_message.call_args.args[3]))

            service.handle_callback({
                "id": "confirm-create",
                "data": "createuser:987654321:50",
                "from": {"id": 100, "first_name": "Owner"},
                "message": {"message_id": 11, "chat": {"id": 100}},
            })

            self.assertEqual(store.quota(987654321), 50)
            self.assertFalse(store.is_admin(987654321))
            self.assertIn("普通用戶", api.edit_message.call_args.args[2])

    def test_owner_can_cancel_unknown_user_creation(self):
        with tempfile.TemporaryDirectory() as temporary:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            api = MagicMock()
            service = bot.Bot(api, store)
            service.handle_update({
                "message": {
                    "message_id": 10,
                    "from": {"id": 100, "first_name": "Owner"},
                    "chat": {"id": 100},
                    "text": "987654321",
                }
            })
            service.handle_callback({
                "id": "cancel-create",
                "data": "cancelcreate:987654321",
                "from": {"id": 100, "first_name": "Owner"},
                "message": {"message_id": 11, "chat": {"id": 100}},
            })

            self.assertFalse(store.has_user(987654321))
            self.assertIn("已取消", api.edit_message.call_args.args[2])

    def test_owner_search_requires_confirmation_for_unknown_low_user_id(self):
        with tempfile.TemporaryDirectory() as temporary:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            api = MagicMock()
            service = bot.Bot(api, store)
            service.pending_user_searches.add(100)
            service.handle_update({
                "message": {
                    "message_id": 10,
                    "from": {"id": 100, "first_name": "Owner"},
                    "chat": {"id": 100},
                    "text": "12345",
                }
            })

            self.assertFalse(store.has_user(12345))
            self.assertIn("createuser:12345:50", str(api.send_message.call_args.args[3]))

    def test_telegram_user_id_shortcut_range(self):
        self.assertFalse(bot.is_telegram_user_id_shortcut(99_999))
        self.assertTrue(bot.is_telegram_user_id_shortcut(100_000))
        self.assertTrue(bot.is_telegram_user_id_shortcut((1 << 52) - 1))
        self.assertFalse(bot.is_telegram_user_id_shortcut(1 << 52))

    def test_owner_small_number_is_not_treated_as_user_id(self):
        with tempfile.TemporaryDirectory() as temporary:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            api = MagicMock()
            service = bot.Bot(api, store)
            service.handle_update({
                "message": {
                    "message_id": 10,
                    "from": {"id": 100, "first_name": "Owner"},
                    "chat": {"id": 100},
                    "text": "50",
                }
            })

            self.assertNotIn("50", store.data["users"])
            api.send_message.assert_called_once_with(100, bot.public_text("zh", "url_only"), 10)
            api.set_reaction.assert_called_once_with(100, 10, "🤔")

    def test_owner_numeric_quota_change_requires_confirmation(self):
        with tempfile.TemporaryDirectory() as temporary:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            api = MagicMock()
            service = bot.Bot(api, store)
            service.handle_update({
                "message": {
                    "message_id": 10,
                    "from": {"id": 100, "first_name": "Owner"},
                    "chat": {"id": 100},
                    "text": "987654321 100",
                }
            })
            self.assertFalse(store.has_user(987654321))
            service.handle_callback({
                "id": "confirm-quota-create",
                "data": "createuser:987654321:100",
                "from": {"id": 100, "first_name": "Owner"},
                "message": {"message_id": 11, "chat": {"id": 100}},
            })
            self.assertEqual(store.quota(987654321), 100)

            api.reset_mock()
            service.handle_update({
                "message": {
                    "message_id": 12,
                    "from": {"id": 100, "first_name": "Owner"},
                    "chat": {"id": 100},
                    "text": "987654321 200",
                }
            })
            self.assertEqual(store.quota(987654321), 100)
            self.assertIn(
                "confirmquota:987654321:200",
                str(api.send_message.call_args.args[3]),
            )
            service.handle_callback({
                "id": "confirm-quota-change",
                "data": "confirmquota:987654321:200",
                "from": {"id": 100, "first_name": "Owner"},
                "message": {"message_id": 12, "chat": {"id": 100}},
            })
            self.assertEqual(store.quota(987654321), 200)

            service.handle_update({
                "message": {
                    "message_id": 13,
                    "from": {"id": 100, "first_name": "Owner"},
                    "chat": {"id": 100},
                    "text": "987654321 50",
                }
            })
            service.handle_callback({
                "id": "cancel-quota-change",
                "data": "cancelquota:987654321",
                "from": {"id": 100, "first_name": "Owner"},
                "message": {"message_id": 13, "chat": {"id": 100}},
            })
            self.assertEqual(store.quota(987654321), 200)

            store.set_quota(200, None)
            api.reset_mock()
            service.handle_update({
                "message": {
                    "message_id": 11,
                    "from": {"id": 200, "first_name": "Admin"},
                    "chat": {"id": 200},
                    "text": "987654321 50",
                }
            })
            self.assertEqual(store.quota(987654321), 200)
            self.assertIn(
                "confirmquota:987654321:50",
                str(api.send_message.call_args.args[3]),
            )
            service.handle_callback({
                "id": "admin-confirm-quota-change",
                "data": "confirmquota:987654321:50",
                "from": {"id": 200, "first_name": "Admin"},
                "message": {"message_id": 11, "chat": {"id": 200}},
            })
            self.assertEqual(store.quota(987654321), 50)

    def test_all_roles_share_minimal_help_submenu_in_four_languages(self):
        for language in bot.PUBLIC_TEXT:
            for contact in ("", "https://example.com/contact?a=1&b=2"):
                with self.subTest(language=language, contact=bool(contact)), tempfile.TemporaryDirectory() as temporary, \
                     patch.object(bot, "OWNER_CONTACT_URL", contact):
                    store = bot.ACLStore(Path(temporary) / "acl.json", 100)
                    store.set_quota(200, None)
                    store.set_quota(300, 50)
                    api = MagicMock()
                    service = bot.Bot(api, store)
                    expected = bot.public_help_text(language)
                    for user_id in (100, 200, 300, 400):
                        store.set_language(user_id, language)
                        service.handle_update({"message": {"message_id": 1, "from": {"id": user_id},
                                                           "chat": {"id": user_id}, "text": "/help"}})
                        self.assertEqual(api.send_message.call_args.args[1], expected)
                        self.assertEqual(api.send_message.call_args.args[3], bot.public_help_keyboard(language))
                        self.assertEqual(api.send_message.call_args.kwargs["parse_mode"], "HTML")
                        action = "nav:help" if store.is_admin(user_id) else "public:help"
                        service.handle_callback({"id": "help", "data": action, "from": {"id": user_id},
                                                 "message": {"message_id": 1, "chat": {"id": user_id}}})
                        self.assertEqual(api.edit_message.call_args.args[2], expected)
                        self.assertEqual(api.edit_message.call_args.args[3], bot.public_help_keyboard(language))
                        self.assertEqual(api.edit_message.call_args.kwargs["parse_mode"], "HTML")
                        service.handle_callback({"id": "back", "data": "public:main", "from": {"id": user_id},
                                                 "message": {"message_id": 1, "chat": {"id": user_id}}})
                        with bot.language_scope(language):
                            self.assertEqual(api.edit_message.call_args.args[3],
                                             bot.start_keyboard(language, store.is_admin(user_id), store.is_allowed(user_id)))
                    for detail in ("User ID", "FxTwitter", "gallery-dl", "yt-dlp", "50 MB", "Owner guide", "管理員", "管理员", "管理者"):
                        self.assertNotIn(detail, expected)
                    self.assertLess(len(expected), 350)
                    service.stop()
                    service.inline_executor.shutdown(wait=True)

    def test_quota_shortcut_hint_is_local_to_editable_user_details(self):
        for language in bot.PUBLIC_TEXT:
            with self.subTest(language=language), tempfile.TemporaryDirectory() as temporary, bot.language_scope(language):
                store = bot.ACLStore(Path(temporary) / "acl.json", 100)
                store.set_quota(200, None)
                store.set_quota(300, 50)
                service = bot.Bot(MagicMock(), store)
                hint = bot.admin_text("quota_shortcut").format(user_id=300)
                self.assertIn(hint, service.user_search_result(300, 100)[0])
                self.assertIn(hint, service.user_search_result(300, 200)[0])
                for target, actor in ((100, 100), (100, 200), (200, 200)):
                    self.assertNotIn(bot.admin_text("quota_shortcut").format(user_id=target), service.user_search_result(target, actor)[0])
                service.stop()
                service.inline_executor.shutdown(wait=True)

    def test_administrator_numeric_shortcut_creates_only_non_privileged_users(self):
        with tempfile.TemporaryDirectory() as temporary:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            store.set_quota(200, None)
            store.set_quota(987654322, None)
            api = MagicMock()
            service = bot.Bot(api, store)
            service.handle_update({
                "message": {
                    "message_id": 10,
                    "from": {"id": 200, "first_name": "Admin"},
                    "chat": {"id": 200},
                    "text": "987654321 75",
                }
            })
            self.assertIn("createuser:987654321:75", str(api.send_message.call_args.args[3]))
            service.handle_callback({
                "id": "admin-create",
                "data": "createuser:987654321:75",
                "from": {"id": 200, "first_name": "Admin"},
                "message": {"message_id": 10, "chat": {"id": 200}},
            })
            self.assertEqual(store.quota(987654321), 75)

            api.reset_mock()
            service.handle_update({
                "message": {
                    "message_id": 11,
                    "from": {"id": 200, "first_name": "Admin"},
                    "chat": {"id": 200},
                    "text": "987654322 50",
                }
            })
            self.assertEqual(store.quota(987654322), None)
            self.assertIn("不能修改其他管理員", api.send_message.call_args.args[1])

    def test_blocked_user_is_silently_ignored(self):
        with tempfile.TemporaryDirectory() as temporary:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            store.set_quota(200, -1)
            api = MagicMock()
            service = bot.Bot(api, store)
            service.handle_update({
                "message": {
                    "message_id": 10,
                    "from": {"id": 200, "first_name": "Blocked"},
                    "chat": {"id": 200},
                    "text": "/start",
                }
            })
            service.handle_callback({
                "id": "blocked-callback",
                "data": "apply",
                "from": {"id": 200, "first_name": "Blocked"},
                "message": {"message_id": 11, "chat": {"id": 200}},
            })

            api.send_message.assert_not_called()
            api.answer_callback.assert_not_called()

    def test_administrator_sees_full_menu_but_restricted_actions_fail(self):
        with tempfile.TemporaryDirectory() as temporary:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            store.set_quota(200, None)
            api = MagicMock()
            service = bot.Bot(api, store)
            service.handle_update({
                "message": {
                    "message_id": 10,
                    "from": {"id": 200, "first_name": "Admin"},
                    "chat": {"id": 200},
                    "text": "/start",
                }
            })
            self.assertEqual(
                api.send_message.call_args.args[3],
                bot.start_keyboard("zh", True, True),
            )

            api.reset_mock()
            service.handle_callback({
                "id": "cookie-callback",
                "data": "nav:cookies",
                "from": {"id": 200, "first_name": "Admin"},
                "message": {"message_id": 11, "chat": {"id": 200}},
            })
            api.answer_callback.assert_called_once_with(
                "cookie-callback", "Cookies 只允許所有者管理。", alert=True
            )

            api.reset_mock()
            service.handle_callback({
                "id": "external-callback",
                "data": "externaltoggle:0",
                "from": {"id": 200, "first_name": "Admin"},
                "message": {"message_id": 12, "chat": {"id": 200}},
            })
            api.answer_callback.assert_called_once_with(
                "external-callback", "使用開關只允許所有者切換。", alert=True
            )

            api.reset_mock()
            service.handle_callback({
                "id": "auto-approve-callback",
                "data": "autoapprovetoggle:0",
                "from": {"id": 200, "first_name": "Admin"},
                "message": {"message_id": 13, "chat": {"id": 200}},
            })
            api.answer_callback.assert_called_once_with(
                "auto-approve-callback",
                "自動通過只允許所有者切換。",
                alert=True,
            )

            api.reset_mock()
            service.handle_callback({
                "id": "ordinary-cookies-callback",
                "data": "ordinarycookiestoggle:0",
                "from": {"id": 200, "first_name": "Admin"},
                "message": {"message_id": 14, "chat": {"id": 200}},
            })
            api.answer_callback.assert_called_once_with(
                "ordinary-cookies-callback",
                "Cookies 開關只允許所有者切換。",
                alert=True,
            )

    def test_administrator_cannot_modify_privileged_users_or_create_admins(self):
        with tempfile.TemporaryDirectory() as temporary:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            store.set_quota(200, None)
            store.set_quota(300, None)
            store.set_quota(400, 50)
            api = MagicMock()
            service = bot.Bot(api, store)

            def callback(data: str, callback_id: str) -> None:
                service.handle_callback({
                    "id": callback_id,
                    "data": data,
                    "from": {"id": 200, "first_name": "Admin"},
                    "message": {"message_id": 20, "chat": {"id": 200}},
                })

            for target, expected in (
                (100, "所有者"),
                (200, "自己"),
                (300, "其他管理員"),
            ):
                api.reset_mock()
                callback(f"quota:{target}:50", f"protected-{target}")
                self.assertIn(expected, api.answer_callback.call_args.args[1])
                self.assertTrue(api.answer_callback.call_args.kwargs["alert"])

            api.reset_mock()
            callback("quotamenu:400", "ordinary-menu")
            keyboard = api.edit_message.call_args.args[3]
            self.assertNotIn("unlimited", str(keyboard))

            api.reset_mock()
            callback("quota:400:unlimited", "promote")
            self.assertEqual(store.quota(400), 50)
            self.assertIn("只有所有者", api.answer_callback.call_args.args[1])

            api.reset_mock()
            callback("quota:400:100", "ordinary")
            self.assertEqual(store.quota(400), 100)

    def test_hidden_commands_obey_administrator_hierarchy(self):
        with tempfile.TemporaryDirectory() as temporary:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            store.set_quota(200, None)
            store.set_quota(300, None)
            api = MagicMock()
            service = bot.Bot(api, store)
            service.handle_update({
                "message": {
                    "message_id": 10,
                    "from": {"id": 200, "first_name": "Admin"},
                    "chat": {"id": 200, "type": "private"},
                    "text": "/limit 300 50",
                }
            })

            self.assertIsNone(store.quota(300))
            self.assertIn("其他管理員", api.send_message.call_args.args[1])

    def test_management_and_cookie_import_are_private_chat_only(self):
        with tempfile.TemporaryDirectory() as temporary:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            store.set_quota(200, None)
            api = MagicMock()
            service = bot.Bot(api, store)
            service.handle_update({
                "message": {
                    "message_id": 10,
                    "from": {"id": 200, "first_name": "Admin"},
                    "chat": {"id": -100123, "type": "supergroup"},
                    "text": "/users",
                }
            })
            self.assertIn("Bot 私聊", api.send_message.call_args.args[1])

            api.reset_mock()
            service.handle_update({
                "message": {
                    "message_id": 11,
                    "from": {"id": 100, "first_name": "Owner"},
                    "chat": {"id": -100123, "type": "supergroup"},
                    "document": {"file_id": "cookie-file", "file_size": 100},
                }
            })
            self.assertIn("Cookies 只允許在 Bot 私聊", api.send_message.call_args.args[1])
            api.download_file.assert_not_called()

    def test_malformed_management_callbacks_are_rejected(self):
        with tempfile.TemporaryDirectory() as temporary:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            store.set_quota(200, None)
            store.set_quota(400, 50)
            api = MagicMock()
            service = bot.Bot(api, store)
            for callback_id, data in (
                ("bad-quota", "quota:400:not-a-number"),
                ("bad-page", "userspage:-1"),
                ("bad-id", f"quotamenu:{1 << 52}"),
            ):
                api.reset_mock()
                service.handle_callback({
                    "id": callback_id,
                    "data": data,
                    "from": {"id": 200, "first_name": "Admin"},
                    "message": {"message_id": 20, "chat": {"id": 200}},
                })
                self.assertTrue(api.answer_callback.call_args.kwargs["alert"])
            self.assertEqual(store.quota(400), 50)


class TelegramConfigurationTests(unittest.TestCase):
    def test_message_methods_forward_html_parse_mode(self):
        api = bot.TelegramAPI("12345678:test-token-value-for-unit-tests")
        api.call = MagicMock()
        api.send_message(100, "<code>100</code>", parse_mode="HTML")
        self.assertEqual(api.call.call_args.args[1]["parse_mode"], "HTML")
        api.edit_message(100, 10, "<code>100</code>", parse_mode="HTML")
        self.assertEqual(api.call.call_args.args[1]["parse_mode"], "HTML")

    def test_access_guide_does_not_expose_auto_approve_in_any_language(self):
        for language in bot.PUBLIC_TEXT:
            guide = bot.access_request_text(200, language)
            self.assertIn(bot.public_text(language, "access"), guide)
            self.assertNotIn("Owner:", guide)
            self.assertNotIn("Contact the owner", guide)

    def test_public_languages_have_matching_keys_and_placeholders(self):
        expected_keys = set(bot.PUBLIC_TEXT["zh"])
        placeholder_pattern = bot.re.compile(r"\{([A-Za-z_][A-Za-z0-9_]*)\}")
        for language, messages in bot.PUBLIC_TEXT.items():
            self.assertEqual(set(messages), expected_keys, language)
            self.assertIn(bot.BOT_MENTION, messages["help_allowed"])
        for key in expected_keys:
            placeholders = {
                language: set(placeholder_pattern.findall(messages[key]))
                for language, messages in bot.PUBLIC_TEXT.items()
            }
            self.assertEqual(
                len({frozenset(values) for values in placeholders.values()}),
                1,
                f"{key}: {placeholders}",
            )

    def test_command_menu_exposes_start_and_id_to_all_private_users(self):
        api = bot.TelegramAPI("12345678:test-token-value-for-unit-tests")
        api.call = MagicMock()
        api.configure_commands()

        command_call = api.call.call_args_list[0].args
        commands = json.loads(command_call[1]["commands"])
        self.assertEqual(
            [command["command"] for command in commands],
            ["start", "id"],
        )
        self.assertEqual(
            json.loads(command_call[1]["scope"]),
            {"type": "all_private_chats"},
        )
        command_calls = api.call.call_args_list[:4]
        self.assertEqual(
            [call.args[1].get("language_code", "") for call in command_calls],
            ["", "zh", "en", "ja"],
        )
        self.assertEqual(
            json.loads(command_calls[1].args[1]["commands"])[0]["description"],
            "启动并显示操作菜单",
        )
        self.assertEqual(
            json.loads(command_calls[2].args[1]["commands"])[0]["description"],
            "Start and show the options",
        )
        self.assertEqual(
            json.loads(command_calls[3].args[1]["commands"])[0]["description"],
            "起動してメニューを表示",
        )

    def test_profile_descriptions_are_configured_for_all_languages(self):
        api = bot.TelegramAPI("12345678:test-token-value-for-unit-tests")
        api.call = MagicMock()
        api.configure_profile()

        self.assertEqual(api.call.call_count, 8)
        language_codes = set()
        descriptions = []
        for call in api.call.call_args_list:
            method, data = call.args
            if "language_code" in data:
                language_codes.add(data["language_code"])
            if method == "setMyShortDescription":
                self.assertLessEqual(len(data["short_description"]), 120)
            elif method == "setMyDescription":
                self.assertLessEqual(len(data["description"]), 512)
                descriptions.append(data["description"])
            else:
                self.fail(f"Unexpected API method: {method}")
        self.assertEqual(language_codes, {"zh", "en", "ja"})
        self.assertEqual(len(descriptions), 4)
        self.assertTrue(all(bot.BOT_MENTION in value for value in descriptions))
        localized = {call.args[1].get("language_code", ""): call.args[1]["description"]
                     for call in api.call.call_args_list if call.args[0] == "setMyDescription"}
        self.assertIn("发送", localized["zh"])
        self.assertIn("傳送", localized[""])
        self.assertNotIn("zh-cn", localized)


class MediaTests(unittest.TestCase):
    def test_each_extractor_stage_preserves_completed_files_on_failure(self):
        methods = ["gallery-dl（匿名）", "gallery-dl（Cookies）", "yt-dlp（匿名）", "yt-dlp（Cookies）"]
        errors = [subprocess.TimeoutExpired("extractor", 240), OSError("interrupted"), ValueError("directory limit")]
        for stage, method in enumerate(methods):
            for error in errors:
                with self.subTest(stage=stage, error=type(error).__name__), tempfile.TemporaryDirectory() as temporary:
                    directory = Path(temporary)
                    cookies = directory / "cookies.txt"
                    cookies.write_text("example", encoding="utf-8")
                    complete = directory / "complete.jpg"
                    attempts = []
                    def extract(command, timeout, directory):
                        attempts.append(command)
                        if len(attempts) == stage + 1:
                            complete.write_bytes(b"complete")
                            (directory / "incomplete.mp4.part").write_bytes(b"partial")
                            raise error
                        return subprocess.CompletedProcess(command, 0, "no media")
                    with patch.object(bot, "COOKIES_PATH", cookies), \
                         patch.object(bot, "run_command", side_effect=extract), \
                         patch.object(bot.shutil, "disk_usage", return_value=MagicMock(free=10**12)), \
                         self.assertLogs(bot.LOG, level="WARNING"):
                        files, actual_method, invalid = bot.download_media("https://x.com/example/status/123", directory)
                    self.assertEqual(files, [complete])
                    self.assertEqual(actual_method, method)
                    self.assertEqual(len(attempts), stage + 1)
                    self.assertFalse(invalid)

    def test_failed_extractor_falls_back_or_still_delivers_fetched_text(self):
        for recovered in (False, True):
            with self.subTest(recovered=recovered), tempfile.TemporaryDirectory() as temporary:
                directory = Path(temporary)
                tweet = {"id": "123", "text": "already fetched text", "media": {"all": [
                    {"type": "photo", "url": "https://pbs.twimg.com/example.jpg"}
                ]}}
                service = bot.Bot(MagicMock(), bot.ACLStore(directory / "acl.json", 100))
                attempts = []
                def extract(command, timeout, directory):
                    attempts.append(command)
                    if recovered and len(attempts) == 2:
                        (directory / "complete.jpg").write_bytes(b"complete")
                        return subprocess.CompletedProcess(command, 0, "ok")
                    raise subprocess.TimeoutExpired(command, timeout)
                with patch.object(bot, "TMP_DIR", directory), \
                     patch.object(bot, "COOKIES_PATH", directory / "missing-cookies.txt"), \
                     patch.object(bot, "media_disk_available", return_value=True), \
                     patch.object(bot.shutil, "disk_usage", return_value=MagicMock(free=10**12)), \
                     patch.object(bot, "fetch_fxtwitter", return_value=tweet), \
                     patch.object(bot, "download_fxtwitter_media", return_value=([], 0)), \
                     patch.object(bot, "run_command", side_effect=extract), \
                     patch.object(bot, "prepare_image", side_effect=lambda path: path), \
                     self.assertLogs(bot.LOG, level="WARNING"):
                    service.process_url(100, 1, 100, "https://x.com/example/status/123")
                self.assertEqual(len(attempts), 2)
                if recovered:
                    self.assertIn("already fetched text", service.api.send_previews.call_args.args[2])
                    service.api.send_message.assert_not_called()
                else:
                    self.assertIn("already fetched text", service.api.send_message.call_args_list[0].args[1])
                    self.assertEqual(service.api.send_message.call_args.args[1], bot.public_text("zh", "media_skipped"))
                service.stop()
                service.inline_executor.shutdown(wait=True)

    def test_low_disk_space_does_not_start_extractor_retries(self):
        with tempfile.TemporaryDirectory() as temporary, patch.object(bot, "COOKIES_PATH", Path(temporary) / "missing"), \
             patch.object(bot.shutil, "disk_usage", return_value=MagicMock(free=0)), \
             patch.object(bot, "run_command") as runner, self.assertLogs(bot.LOG, level="WARNING"):
            files, _, _ = bot.download_media("https://x.com/example/status/123", Path(temporary))
            self.assertEqual(files, [])
            runner.assert_not_called()

    def test_text_only_and_document_only_posts_use_message_not_caption_limit(self):
        for language in bot.PUBLIC_TEXT:
            for suffix in (None, ".webm", ".jpg"):
                with self.subTest(language=language, suffix=suffix), tempfile.TemporaryDirectory() as temporary:
                    directory = Path(temporary)
                    files = []
                    if suffix:
                        path = directory / ("media" + suffix)
                        path.write_bytes(b"media")
                        files.append(path)
                    text = "a" * 2990 + "END_MARKER"
                    tweet = {"id": "123", "text": text, "author": {"name": "Example", "screen_name": "example"}}
                    store = bot.ACLStore(directory / "acl.json", 100)
                    store.set_language(100, language)
                    store.toggle_debug_mode(100)
                    api = bot.TelegramAPI("YOUR_API_TOKEN")
                    api.call = MagicMock(return_value={"message_id": 1})
                    service = bot.Bot(api, store)
                    with patch.object(bot, "TMP_DIR", directory), patch.object(bot, "media_disk_available", return_value=True), \
                         patch.object(bot, "fetch_fxtwitter", return_value=tweet), \
                         patch.object(bot, "download_media", return_value=(files, "gallery-dl（匿名）", False)), \
                         patch.object(bot, "prepare_image", side_effect=lambda path: path):
                        service.process_url(100, 1, 100, "https://x.com/example/status/123")
                    calls = [call for call in api.call.call_args_list if call.args[0] in {"sendMessage", "sendPhoto"}]
                    self.assertEqual(len(calls), 1)
                    method, data = calls[0].args[:2]
                    output = data["caption"] if method == "sendPhoto" else data["text"]
                    self.assertEqual("END_MARKER" in output, suffix != ".jpg")
                    self.assertIn('<a href="https://x.com/example">Example</a>:', output)
                    self.assertIn("https://x.com/example/status/123", output)
                    self.assertEqual(data["parse_mode"], "HTML")
                    plain = bot.html.unescape(bot.re.sub("<[^>]*>", "", output))
                    self.assertLessEqual(len(plain), 1024 if suffix == ".jpg" else 4096)
                    self.assertIn("gallery-dl", output)
                    service.stop()
                    service.inline_executor.shutdown(wait=True)

    def test_custom_video_limit_notice_does_not_blame_telegram(self):
        for language in bot.PUBLIC_TEXT:
            for limit in (10_000_000, 50_000_000):
                for direct in (False, True):
                    with self.subTest(language=language, limit=limit, direct=direct), tempfile.TemporaryDirectory() as temporary:
                        directory = Path(temporary)
                        video = directory / "video.mp4"
                        video.write_bytes(b"video")
                        tweet = {"id": "123", "text": "example", "media": {"all": [
                            {"type": "video", "url": "https://video.twimg.com/example.mp4"}
                        ]}}
                        store = bot.ACLStore(directory / "acl.json", 100)
                        store.set_language(100, language)
                        service = bot.Bot(MagicMock(), store)
                        stat = Path.stat
                        def oversized(path, *args, **kwargs):
                            return MagicMock(st_size=limit + 1) if path == video else stat(path, *args, **kwargs)
                        with patch.object(bot, "TMP_DIR", directory), patch.object(bot, "media_disk_available", return_value=True), \
                             patch.object(bot, "MAX_VIDEO_BYTES", limit), patch.object(bot, "fetch_fxtwitter", return_value=tweet), \
                             patch.object(bot, "download_fxtwitter_media", return_value=([], 1 if direct else 0)), \
                             patch.object(bot, "download_media", return_value=([] if direct else [video], "", False)), \
                             patch.object(Path, "stat", oversized):
                            service.process_url(100, 1, 100, "https://x.com/example/status/123")
                        key = "video_oversized" if limit == 50_000_000 else "video_limited"
                        self.assertEqual(service.api.send_message.call_args.args[1], bot.public_text(language, key, count=1))
                        service.stop()
                        service.inline_executor.shutdown(wait=True)

    def test_direct_media_keeps_completed_files_when_resources_run_out(self):
        for exhausted in ("between_items", "during_item", "disk"):
            with self.subTest(exhausted=exhausted), tempfile.TemporaryDirectory() as temporary:
                directory = Path(temporary)
                tweet = {"media": {"all": [
                    {"type": "photo", "url": f"https://pbs.twimg.com/{index}.jpg"}
                    for index in range(3)
                ]}}
                clock = MagicMock(return_value=0)
                disk = MagicMock(return_value=MagicMock(free=10**12))
                first = MagicMock(headers={})
                first.__enter__.return_value = first
                def first_chunks(*args, **kwargs):
                    if first_chunks.done:
                        if exhausted == "between_items":
                            clock.return_value = 241
                        elif exhausted == "disk":
                            disk.return_value.free = 0
                        return b""
                    first_chunks.done = True
                    return b"complete"
                first_chunks.done = False
                first.raw.read1.side_effect = first_chunks
                second = MagicMock(headers={})
                second.__enter__.return_value = second
                def second_chunks(*args, **kwargs):
                    clock.return_value = 241
                    return b"partial"
                second.raw.read1.side_effect = second_chunks
                with patch.object(bot, "trusted_twimg_response", side_effect=[first, second]) as download, \
                     patch.object(bot.time, "monotonic", clock), \
                     patch.object(bot.shutil, "disk_usage", disk), patch.object(bot.LOG, "warning"), \
                     patch.object(bot, "ThreadPoolExecutor") as executor:
                    # Isolate the completed-file lifecycle; concurrency is tested separately.
                    executor.return_value.__enter__.return_value.map.side_effect = map
                    files, oversized = bot.download_fxtwitter_media(tweet, directory)
                self.assertEqual(files, [directory / "fxtwitter_1.jpg"])
                self.assertEqual(files[0].read_bytes(), b"complete")
                self.assertEqual(list(directory.iterdir()), files)
                self.assertEqual(oversized, 0)
                self.assertLessEqual(download.call_count, 2)
                self.assertGreaterEqual(download.call_count, 1)

    def test_partial_direct_failure_delivers_success_and_localized_skip_notice(self):
        for language in bot.PUBLIC_TEXT:
            for failure in ("connection", "deadline"):
                with self.subTest(language=language, failure=failure), tempfile.TemporaryDirectory() as temporary:
                    directory = Path(temporary)
                    store = bot.ACLStore(directory / "acl.json", 100)
                    store.add(200)
                    store.set_language(200, language)
                    service = bot.Bot(MagicMock(), store)
                    tweet = {"id": "123", "text": "example text", "media": {"all": [
                        {"type": "photo", "url": f"https://pbs.twimg.com/{index}.jpg"}
                        for index in range(2)
                    ]}}
                    clock = MagicMock(return_value=0)
                    response = MagicMock(headers={})
                    response.__enter__.return_value = response
                    def chunks(*args, **kwargs):
                        if chunks.done:
                            if failure == "deadline":
                                clock.return_value = 241
                            return b""
                        chunks.done = True
                        return b"image"
                    chunks.done = False
                    response.raw.read1.side_effect = chunks
                    with patch.object(bot, "TMP_DIR", directory), \
                         patch.object(bot, "fetch_fxtwitter", return_value=tweet), \
                         patch.object(bot, "trusted_twimg_response", side_effect=[response, bot.requests.ConnectionError("failed")]), \
                         patch.object(bot.time, "monotonic", clock), \
                         patch.object(bot.shutil, "disk_usage", return_value=MagicMock(free=10**12)), \
                         patch.object(bot, "prepare_image", side_effect=lambda path: path), \
                         patch.object(bot, "download_media", return_value=([], "", False)) as fallback, patch.object(bot.LOG, "warning"):
                        service.process_url(200, 1, 200, "https://x.com/example/status/123")
                    if failure == "deadline":
                        fallback.assert_not_called()
                    else:
                        fallback.assert_called_once()
                        self.assertEqual(fallback.call_args.kwargs["indices"], {2})
                    service.api.send_previews.assert_called_once()
                    self.assertEqual(len(service.api.send_previews.call_args.args[1]), 1)
                    self.assertIn("example text", service.api.send_previews.call_args.args[2])
                    service.api.send_documents.assert_called_once()
                    service.api.send_message.assert_called_once_with(200, bot.public_text(language, "media_skipped"))
                    self.assertFalse(list(directory.glob("tweet-*")))
                    service.stop()
                    service.inline_executor.shutdown(wait=True)

    def test_missing_media_notice_does_not_duplicate_known_rejection(self):
        for language in bot.PUBLIC_TEXT:
            for missing in (False, True):
                with self.subTest(language=language, missing=missing), tempfile.TemporaryDirectory() as temporary:
                    directory = Path(temporary)
                    image = directory / "image.jpg"
                    image.write_bytes(b"image")
                    tweet = {"id": "123", "text": "example", "media": {"all": [
                        {"type": "photo", "url": "https://pbs.twimg.com/image.jpg"},
                        {"type": "video", "url": "https://video.twimg.com/large.mp4"},
                    ] + ([{"type": "photo", "url": "https://pbs.twimg.com/missing.jpg"}] if missing else [])}}
                    store = bot.ACLStore(directory / "acl.json", 100)
                    store.set_language(100, language)
                    service = bot.Bot(MagicMock(), store)
                    with patch.object(bot, "TMP_DIR", directory), \
                         patch.object(bot, "media_disk_available", return_value=True), \
                         patch.object(bot, "fetch_fxtwitter", return_value=tweet), \
                         patch.object(bot, "download_fxtwitter_media", return_value=([image], 1)), \
                         patch.object(bot, "prepare_image", side_effect=lambda path: path):
                        service.process_url(100, 1, 100, "https://x.com/example/status/123")
                    messages = [call.args[1] for call in service.api.send_message.call_args_list]
                    expected = [bot.public_text(language, "video_oversized", count=1)]
                    if missing:
                        expected.append(bot.public_text(language, "media_skipped"))
                    self.assertEqual(messages, expected)
                    service.stop()
                    service.inline_executor.shutdown(wait=True)

    def test_extractor_rename_race_cannot_bypass_deadline(self):
        with tempfile.TemporaryDirectory() as temporary, patch.object(bot.subprocess, "Popen") as start, patch.object(bot.time, "monotonic", side_effect=[0, 2]), patch.object(Path, "rglob", side_effect=FileNotFoundError), patch.object(bot.os, "killpg", create=True) as kill_group:
            process = start.return_value
            process.poll.return_value = None
            with self.assertRaises(subprocess.TimeoutExpired):
                bot.run_command(["extractor"], timeout=1, directory=Path(temporary))
            if os.name == "nt":
                process.kill.assert_called_once()
            else:
                kill_group.assert_called_once()

    def test_direct_media_stream_error_removes_partial_file(self):
        response = MagicMock()
        response.__enter__.return_value = response
        response.headers = {}
        response.raw.read1.side_effect = [b"partial", bot.StreamHTTPError("interrupted")]
        with tempfile.TemporaryDirectory() as temporary, patch.object(bot, "fxtwitter_media", return_value=[{"type": "photo", "url": "https://pbs.twimg.com/media/example.jpg"}]), patch.object(bot, "trusted_twimg_response", return_value=response), patch.object(bot.shutil, "disk_usage", return_value=MagicMock(free=10**12)), self.assertLogs(bot.LOG, level="WARNING"):
            files, _ = bot.download_fxtwitter_media({}, Path(temporary))
            self.assertEqual(files, [])
            self.assertEqual(list(Path(temporary).iterdir()), [])

    def test_disk_scan_ignores_files_removed_by_another_worker(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            victim = root / "partial.bin"
            victim.write_bytes(b"x")
            original = Path.is_file
            def disappearing(path):
                result = original(path)
                if path == victim and result:
                    victim.unlink()
                return result
            with patch.object(bot, "TMP_DIR", root), patch.object(Path, "is_file", disappearing), patch.object(bot.shutil, "disk_usage", return_value=MagicMock(free=bot.MIN_FREE_DISK_BYTES)):
                self.assertTrue(bot.media_disk_available())

    def test_direct_media_stops_on_deadline_or_low_space_and_cleans_partial(self):
        for exhausted in ("deadline", "disk"):
            with self.subTest(exhausted=exhausted), tempfile.TemporaryDirectory() as temporary:
                clock = MagicMock(return_value=0)
                disk = MagicMock(return_value=MagicMock(free=10**12))
                response = MagicMock()
                response.__enter__.return_value = response
                response.headers = {}
                def chunks():
                    yield b"first"
                    if exhausted == "deadline":
                        clock.return_value = 241
                    else:
                        disk.return_value.free = 0
                    yield b"second"
                iterator = chunks()
                response.raw.read1.side_effect = lambda *args, **kwargs: next(iterator, b"")
                with patch.object(bot, "fxtwitter_media", return_value=[{"type": "photo", "url": "https://pbs.twimg.com/media/example.jpg"}]), patch.object(bot, "trusted_twimg_response", return_value=response), patch.object(bot.time, "monotonic", clock), patch.object(bot.shutil, "disk_usage", disk), self.assertLogs(bot.LOG, level="WARNING"):
                    files, _ = bot.download_fxtwitter_media({}, Path(temporary))
                self.assertEqual(files, [])
                self.assertEqual(list(Path(temporary).iterdir()), [])
                response.__exit__.assert_called_once()

    def test_disk_soft_limits_reject_downloads_and_fail_closed(self):
        with tempfile.TemporaryDirectory() as temporary, patch.object(bot, "TMP_DIR", Path(temporary)), patch.object(
            bot, "TEMP_SOFT_LIMIT_BYTES", 4096
        ), patch.object(bot.shutil, "disk_usage", return_value=MagicMock(free=bot.MIN_FREE_DISK_BYTES)) as usage:
            self.assertTrue(bot.media_disk_available())
            path = Path(temporary) / "media.mp4"
            path.write_bytes(b"x" * 4096)
            self.assertFalse(bot.media_disk_available())
            path.unlink()
            usage.return_value.free = bot.MIN_FREE_DISK_BYTES - 1
            self.assertFalse(bot.media_disk_available())
            usage.side_effect = OSError("unavailable")
            with self.assertLogs(bot.LOG, level="WARNING"):
                self.assertFalse(bot.media_disk_available())

    def test_stale_cleanup_preserves_live_recent_and_unrelated_data(self):
        with tempfile.TemporaryDirectory() as temporary:
            state = Path(temporary)
            root = state / "tmp"
            root.mkdir()
            old = bot.time.time() - bot.TEMP_RETENTION_HOURS * 3600 - 10
            for name in ("tweet-expired", "tweet-active", "tweet-recent-file", "unrelated"):
                directory = root / name
                directory.mkdir()
                file = directory / "media.mp4"
                file.write_bytes(b"data")
                if name != "tweet-recent-file":
                    os.utime(file, (old, old))
                os.utime(directory, (old, old))
            recent = root / "tweet-new"
            recent.mkdir()
            for name in ("acl.json", "cookies.txt", "acl.json.corrupt-1"):
                (state / name).write_bytes(b"preserve")
            with patch.object(bot, "STATE_DIR", state), patch.object(bot, "TMP_DIR", root), patch.object(
                bot, "ACTIVE_MEDIA_DIRS", {root / "tweet-active"}
            ):
                bot.cleanup_stale_media()
            self.assertFalse((root / "tweet-expired").exists())
            self.assertEqual({path.name for path in root.iterdir()}, {
                "tweet-active", "tweet-recent-file", "tweet-new", "unrelated",
            })
            for name in ("acl.json", "cookies.txt", "acl.json.corrupt-1"):
                self.assertEqual((state / name).read_bytes(), b"preserve")

    @unittest.skipIf(os.name == "nt", "symlink protection is verified on Linux")
    def test_media_cleanup_does_not_follow_symlinks(self):
        with tempfile.TemporaryDirectory() as temporary:
            state = Path(temporary)
            root, outside = state / "tmp", state / "outside"
            root.mkdir()
            outside.mkdir()
            target = outside / "important"
            target.write_bytes(b"preserve")
            (root / "tweet-link").symlink_to(outside, target_is_directory=True)
            nested = root / "tweet-expired"
            nested.mkdir()
            (nested / "link").symlink_to(outside, target_is_directory=True)
            old = bot.time.time() - bot.TEMP_RETENTION_HOURS * 3600 - 10
            os.utime(nested / "link", (old, old), follow_symlinks=False)
            os.utime(nested, (old, old))
            with patch.object(bot, "STATE_DIR", state), patch.object(bot, "TMP_DIR", root):
                bot.cleanup_stale_media()
            self.assertFalse(nested.exists())
            self.assertTrue((root / "tweet-link").is_symlink())
            self.assertEqual(target.read_bytes(), b"preserve")
            with patch.object(bot, "TMP_DIR", root / "tweet-link"):
                self.assertFalse(bot.media_disk_available())
                with self.assertLogs(bot.LOG, level="WARNING"):
                    bot.cleanup_stale_media()
            self.assertEqual(target.read_bytes(), b"preserve")

    def test_media_temporary_directory_is_registered_and_removed_on_error(self):
        with tempfile.TemporaryDirectory() as temporary, patch.object(bot, "TMP_DIR", Path(temporary)), patch.object(
            bot, "ACTIVE_MEDIA_DIRS", set()
        ):
            with self.assertRaisesRegex(ValueError, "test failure"):
                with bot.media_temporary_directory() as directory:
                    self.assertIn(directory, bot.ACTIVE_MEDIA_DIRS)
                    (directory / "media.mp4").write_bytes(b"data")
                    raise ValueError("test failure")
            self.assertFalse(directory.exists())
            self.assertFalse(bot.ACTIVE_MEDIA_DIRS)

    def test_low_disk_admission_preserves_quota_and_localized_notice(self):
        for language in bot.PUBLIC_TEXT:
            with self.subTest(language=language), tempfile.TemporaryDirectory() as temporary:
                store = bot.ACLStore(Path(temporary) / "acl.json", 100)
                store.add(200)
                store.set_language(200, language)
                service = bot.Bot(MagicMock(), store)
                with patch.object(bot, "media_disk_available", return_value=False), patch.object(store, "consume") as consume:
                    service.handle_update({"message": {"message_id": 1, "chat": {"id": 200, "type": "private"},
                                                       "from": {"id": 200}, "text": "https://x.com/example/status/123456789"}})
                consume.assert_not_called()
                self.assertFalse(store.data["pending_jobs"])
                self.assertTrue(service.jobs.empty())
                service.api.send_message.assert_called_with(200, bot.public_text(language, "queue_full"), 1)
                service.stop()
                service.inline_executor.shutdown(wait=True)

    def test_extractor_cache_is_temporary_and_not_sent_as_media(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            result = bot.run_command([sys.executable, "-c", "import os; print(os.environ['XDG_CACHE_HOME'])"],
                                     timeout=5, directory=directory)
            self.assertEqual(result.stdout.strip(), str(directory / ".cache"))
            cache = directory / ".cache" / "gallery-dl"
            cache.mkdir(parents=True)
            (cache / "cache.sqlite3").write_bytes(b"cache")
            media = directory / "image.jpg"
            media.write_bytes(b"image")
            self.assertEqual(bot.media_files(directory), [media])

    def test_running_extractor_stops_when_free_space_is_low(self):
        with tempfile.TemporaryDirectory() as temporary, patch.object(
            bot.shutil, "disk_usage", return_value=MagicMock(free=bot.MIN_FREE_DISK_BYTES - 1)
        ):
            with self.assertRaisesRegex(ValueError, "directory limit"):
                bot.run_command([sys.executable, "-c", "import time; time.sleep(10)"],
                                timeout=5, directory=Path(temporary))

    def test_extractor_stops_when_temporary_media_exceeds_limit(self):
        with tempfile.TemporaryDirectory() as temporary, patch.object(
            bot, "MAX_TOTAL_BYTES", 1024
        ):
            directory = Path(temporary)
            command = [sys.executable, "-c", (
                "from pathlib import Path; "
                f"Path({str(directory / 'large.mp4')!r}).write_bytes(b'x' * 4096)"
            )]
            with self.assertRaisesRegex(ValueError, "directory limit"):
                bot.run_command(command, timeout=5, directory=directory)

    def test_extractor_stops_a_running_download_at_the_limit(self):
        with tempfile.TemporaryDirectory() as temporary, patch.object(
            bot, "MAX_TOTAL_BYTES", 2048
        ):
            directory = Path(temporary)
            script = (
                "from pathlib import Path\nimport time\n"
                f"with Path({str(directory / 'growing.mp4')!r}).open('wb') as out:\n"
                "    while True:\n"
                "        out.write(b'x' * 512)\n        out.flush()\n"
                "        time.sleep(0.01)\n"
            )
            with self.assertRaisesRegex(ValueError, "directory limit"):
                bot.run_command(
                    [sys.executable, "-c", script], timeout=5, directory=directory
                )

    def test_extractor_returns_bounded_output(self):
        with tempfile.TemporaryDirectory() as temporary:
            result = bot.run_command(
                [sys.executable, "-c", "print('ok')"],
                timeout=5, directory=Path(temporary),
            )
            self.assertEqual(result.returncode, 0)
            self.assertEqual(result.stdout.strip(), "ok")

    def test_fxtwitter_prefers_largest_mp4(self):
        tweet = {
            "media": {
                "all": [{
                    "type": "video",
                    "url": "https://video.twimg.com/small.mp4",
                    "formats": [
                        {"container": "mp4", "url": "https://video.twimg.com/low.mp4", "width": 320, "height": 180},
                        {"container": "mp4", "url": "https://video.twimg.com/high.mp4", "width": 1280, "height": 720},
                        {"container": "m3u8", "url": "https://video.twimg.com/list.m3u8", "width": 1920, "height": 1080},
                    ],
                }]
            }
        }
        self.assertEqual(
            bot.fxtwitter_media(tweet)[0]["url"],
            "https://video.twimg.com/high.mp4",
        )

    def test_fxtwitter_direct_download_falls_back_to_smaller_video_variant(self):
        tweet = {
            "media": {"all": [{
                "type": "video",
                "formats": [
                    {
                        "container": "mp4",
                        "url": "https://video.twimg.com/high.mp4",
                        "width": 1280,
                        "height": 720,
                    },
                    {
                        "container": "mp4",
                        "url": "https://video.twimg.com/low.mp4",
                        "width": 640,
                        "height": 360,
                    },
                ],
            }]},
        }
        oversized = MagicMock()
        oversized.__enter__.return_value = oversized
        oversized.status_code = 200
        oversized.url = "https://video.twimg.com/high.mp4"
        oversized.headers = {"Content-Length": str(bot.MAX_VIDEO_BYTES + 1)}
        smaller = MagicMock()
        smaller.__enter__.return_value = smaller
        smaller.status_code = 200
        smaller.url = "https://video.twimg.com/low.mp4"
        smaller.headers = {"Content-Length": "5"}
        smaller.raw.read1.side_effect = [b"video", b""]
        session = MagicMock()
        session.get.side_effect = [oversized, smaller]

        with tempfile.TemporaryDirectory() as temporary, patch.object(
            bot, "http_session", return_value=session
        ):
            files, oversized_count = bot.download_fxtwitter_media(
                tweet, Path(temporary)
            )
            self.assertEqual(len(files), 1)
            self.assertEqual(files[0].read_bytes(), b"video")
            self.assertEqual(oversized_count, 0)
            self.assertEqual(session.get.call_count, 2)

    def test_twimg_download_rejects_cross_domain_redirect_before_following_it(self):
        redirect = MagicMock(status_code=302)
        redirect.headers = {"Location": "https://example.com/private.mp4"}
        session = MagicMock()
        session.get.return_value = redirect

        with patch.object(bot, "http_session", return_value=session):
            with self.assertRaisesRegex(ValueError, "left trusted"):
                bot.trusted_twimg_response(
                    "https://video.twimg.com/video.mp4", timeout=(1, 1)
                )

        session.get.assert_called_once()
        redirect.close.assert_called_once()

    def test_process_url_prefers_fxtwitter_direct_media_before_extractors(self):
        tweet = {
            "id": "123",
            "text": "direct",
            "author": {"name": "Author", "screen_name": "author"},
            "media": {"all": [{
                "type": "photo",
                "url": "https://pbs.twimg.com/photo.jpg",
            }, {
                "type": "video",
                "url": "https://video.twimg.com/video.mp4",
            }]},
        }
        with tempfile.TemporaryDirectory() as temporary:
            media = Path(temporary) / "photo.jpg"
            media.write_bytes(b"photo")
            video = Path(temporary) / "video.mp4"
            video.write_bytes(b"video")
            with patch.object(bot, "TMP_DIR", Path(temporary)), patch.object(
                bot, "fetch_fxtwitter", return_value=tweet
            ), patch.object(
                bot, "download_fxtwitter_media", return_value=([media, video], 0)
            ) as direct, patch.object(
                bot, "download_media"
            ) as extractor, patch.object(
                bot, "prepare_image", side_effect=lambda path: path
            ):
                store = bot.ACLStore(Path(temporary) / "acl.json", 100)
                api = MagicMock()
                service = bot.Bot(api, store)
                service.process_url(100, 10, 100, "https://x.com/author/status/123")

            direct.assert_called_once()
            extractor.assert_not_called()
            api.send_previews.assert_called_once()
            self.assertEqual(api.send_previews.call_args.args[1], [media, video])
            # The video preview already is the original file.
            api.send_documents.assert_called_once_with(100, [media], tweet_id="123")

    def test_prepare_image_skips_reencoding_when_already_telegram_safe(self):
        with tempfile.TemporaryDirectory() as temporary:
            image_path = Path(temporary) / "safe.jpg"
            bot.Image.new("RGB", (100, 100), "white").save(image_path, "JPEG")
            with patch.object(bot.ImageOps, "exif_transpose") as transpose:
                prepared = bot.prepare_image(image_path)
            self.assertEqual(prepared, image_path)
            transpose.assert_not_called()

    def test_prepare_image_pads_extreme_ratio_for_telegram_preview(self):
        with tempfile.TemporaryDirectory() as temporary:
            image_path = Path(temporary) / "panorama.jpg"
            bot.Image.new("RGB", (2000, 50), "black").save(image_path, "JPEG")

            prepared = bot.prepare_image(image_path)

            self.assertNotEqual(prepared, image_path)
            with bot.Image.open(prepared) as image:
                self.assertTrue(
                    bot.telegram_photo_dimensions_valid(image.width, image.height)
                )

    def test_primary_tweet_media_does_not_switch_to_quoted_tweet(self):
        deepest = {
            "id": "333",
            "text": "final text",
            "author": {"screen_name": "final_user"},
            "media": {"all": [{
                "type": "photo",
                "url": "https://pbs.twimg.com/final.jpg",
            }]},
        }
        root = {
            "id": "111",
            "text": "outer text",
            "media": {"all": [{
                "type": "photo",
                "url": "https://pbs.twimg.com/outer.jpg",
            }]},
            "quote": {"id": "222", "text": "middle", "quote": deepest},
        }

        self.assertEqual(
            [item["url"] for item in bot.fxtwitter_media(root)],
            ["https://pbs.twimg.com/outer.jpg"],
        )

    def test_video_dimensions_honor_sar_and_rotation(self):
        payload = {
            "streams": [{
                "width": 720,
                "height": 1280,
                "sample_aspect_ratio": "4:3",
                "side_data_list": [{"rotation": 90}],
            }]
        }
        self.assertEqual(bot.parse_video_dimensions(payload), (1280, 960))

    def test_download_disables_quoted_media_accumulation(self):
        completed = MagicMock(stdout="ok")
        with tempfile.TemporaryDirectory() as temporary, patch.object(
            bot, "run_command", return_value=completed
        ) as runner, patch.object(
            bot, "media_files", return_value=[Path(temporary) / "image.jpg"]
        ):
            files, method, cookie_invalid = bot.download_media(
                "https://x.com/user/status/123", Path(temporary)
            )
            command = runner.call_args.args[0]
            self.assertNotIn("--cookies", command)
            self.assertIn("extractor.twitter.quoted=false", command)
            self.assertIn(f"downloader.http.filesize-max={max(bot.MAX_MEDIA_BYTES, bot.MAX_VIDEO_BYTES)}", command)
            self.assertIn("1-20", command)
            self.assertEqual(runner.call_args.kwargs["directory"], Path(temporary))
            self.assertEqual(len(files), 1)
            self.assertEqual(method, "gallery-dl（匿名）")
            self.assertFalse(cookie_invalid)

    def test_download_can_disable_cookie_retries(self):
        completed = MagicMock(stdout="not found")
        with tempfile.TemporaryDirectory() as temporary:
            cookies = Path(temporary) / "cookies.txt"
            cookies.write_text("cookie", encoding="utf-8")
            with patch.object(bot, "COOKIES_PATH", cookies), patch.object(
                bot, "run_command", return_value=completed
            ) as runner, patch.object(bot, "media_files", return_value=[]):
                bot.download_media(
                    "https://x.com/user/status/123",
                    Path(temporary),
                    allow_cookies=False,
                )
            self.assertEqual(runner.call_count, 2)
            for call in runner.call_args_list:
                self.assertNotIn("--cookies", call.args[0])

    def test_process_url_outputs_primary_tweet_instead_of_quote(self):
        deepest = {
            "id": "333",
            "text": "final text",
            "author": {"name": "Final Author", "screen_name": "final_user"},
            "media": {"all": []},
        }
        root = {
            "id": "111",
            "text": "outer text",
            "author": {"name": "Outer Author", "screen_name": "outer_user"},
            "quote": deepest,
        }
        with tempfile.TemporaryDirectory() as temporary, patch.object(
            bot, "TMP_DIR", Path(temporary)
        ), patch.object(
            bot, "fetch_fxtwitter", return_value=root
        ), patch.object(
            bot, "fetch_tweet_text"
        ) as text_fetch, patch.object(
            bot, "download_media", return_value=([], "", False)
        ) as downloader, patch.object(
            bot, "download_fxtwitter_media", return_value=([], 0)
        ):
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            store.toggle_ordinary_user_cookies(100)
            store.add(200)
            api = MagicMock()
            service = bot.Bot(api, store)
            service.process_url(200, 10, 200, "https://x.com/outer/status/111")

            text_fetch.assert_not_called()
            downloader.assert_called_once_with(
                "https://x.com/outer_user/status/111",
                ANY,
                allow_cookies=False,
            )
            bot.download_fxtwitter_media.assert_not_called()
            output = api.send_message.call_args.args[1]
            self.assertIn(
                '<a href="https://x.com/outer_user">Outer Author</a>:\nouter text',
                output,
            )
            self.assertIn("https://x.com/outer_user/status/111", output)
            self.assertNotIn("final text", output)

    def test_webm_is_delivered_as_document_when_it_cannot_be_previewed(self):
        tweet = {
            "id": "123",
            "text": "webm",
            "author": {"name": "Author", "screen_name": "author"},
            "media": {"all": [{"type": "video", "url": "https://video.twimg.com/a.mp4"}]},
        }
        with tempfile.TemporaryDirectory() as temporary:
            media = Path(temporary) / "video.webm"
            media.write_bytes(b"webm")
            with patch.object(bot, "TMP_DIR", Path(temporary)), patch.object(
                bot, "fetch_fxtwitter", return_value=tweet
            ), patch.object(
                bot, "download_fxtwitter_media", return_value=([media], 0)
            ):
                store = bot.ACLStore(Path(temporary) / "acl.json", 100)
                api = bot.TelegramAPI("YOUR_API_TOKEN")
                api.call = MagicMock()
                service = bot.Bot(api, store)
                service.process_url(100, 10, 100, "https://x.com/author/status/123")

            methods = [call.args[0] for call in api.call.call_args_list]
            self.assertEqual(methods, ["sendChatAction", "sendMessage", "sendDocument"])
            message = api.call.call_args_list[1].args[1]
            self.assertIn('<a href="https://x.com/author">Author</a>:\nwebm', message["text"])
            self.assertIn("https://x.com/author/status/123", message["text"])
            self.assertEqual(message["parse_mode"], "HTML")
            service.stop()
            service.inline_executor.shutdown(wait=True)

    def test_mixed_preview_and_document_media_does_not_duplicate_caption(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            photo = directory / "photo.jpg"
            document = directory / "video.webm"
            photo.write_bytes(b"photo")
            document.write_bytes(b"video")
            api = bot.TelegramAPI("YOUR_API_TOKEN")
            api.call = MagicMock(return_value={"message_id": 1})
            api.send_previews(100, [document, photo], "example text", parse_mode="HTML")
            api.call.assert_called_once()
            self.assertEqual(api.call.call_args.args[0], "sendPhoto")
            self.assertEqual(api.call.call_args.args[1]["caption"], "example text")

    def test_document_only_previews_keep_caption_in_every_language(self):
        for language in bot.PUBLIC_TEXT:
            with self.subTest(language=language), tempfile.TemporaryDirectory() as temporary, bot.language_scope(language):
                path = Path(temporary) / "video.webm"
                path.write_bytes(b"video")
                caption = bot.media_caption("Example", "https://x.com/example", "example text", "https://x.com/example/status/123")
                api = bot.TelegramAPI("YOUR_API_TOKEN")
                api.call = MagicMock()
                self.assertEqual(api.send_previews(100, [path, path], caption, parse_mode="HTML"), [])
                api.call.assert_called_once()
                self.assertEqual(api.call.call_args.args[0], "sendMessage")
                self.assertEqual(api.call.call_args.args[1]["text"], caption)
                self.assertEqual(api.call.call_args.args[1]["parse_mode"], "HTML")
                api.call.reset_mock()
                self.assertEqual(api.send_previews(100, [], caption, parse_mode="HTML"), [])
                api.call.assert_not_called()

    def test_original_file_failure_reports_localized_partial_success(self):
        tweet = {
            "id": "123",
            "text": "image",
            "author": {"name": "Author", "screen_name": "author"},
            "media": {"all": [{"type": "photo", "url": "https://pbs.twimg.com/a.jpg"}]},
        }
        with tempfile.TemporaryDirectory() as temporary:
            media = Path(temporary) / "image.jpg"
            media.write_bytes(b"image")
            with patch.object(bot, "TMP_DIR", Path(temporary)), patch.object(
                bot, "fetch_fxtwitter", return_value=tweet
            ), patch.object(
                bot, "download_fxtwitter_media", return_value=([media], 0)
            ), patch.object(bot, "prepare_image", side_effect=lambda path: path), bot.language_scope("ja"):
                store = bot.ACLStore(Path(temporary) / "acl.json", 100)
                store.set_language(100, "ja")
                api = MagicMock()
                api.send_documents.side_effect = RuntimeError("upload failed")
                service = bot.Bot(api, store)
                service.process_url(100, 10, 100, "https://x.com/author/status/123")

            self.assertIn("元ファイル", api.send_message.call_args.args[1])

    def test_unavailable_post_reports_reason_in_each_user_language(self):
        url = "https://x.com/author/status/123"
        for language in ("zh-cn", "zh", "en", "ja"):
            with self.subTest(language=language), tempfile.TemporaryDirectory() as temporary, patch.object(
                bot, "TMP_DIR", Path(temporary)
            ), patch.object(
                bot, "fetch_fxtwitter", return_value=None
            ), patch.object(
                bot, "fetch_tweet_text", return_value=("", "", "")
            ), patch.object(
                bot, "download_media", return_value=([], "", False)
            ):
                store = bot.ACLStore(Path(temporary) / "acl.json", 100)
                store.set_quota(200, 50)
                store.set_language(200, language)
                api = MagicMock()
                bot.Bot(api, store).process_url(200, 10, 200, url)
                self.assertEqual(
                    api.send_message.call_args.args[1],
                    bot.public_text(language, "post_unavailable"),
                )
                api.send_previews.assert_not_called()
                api.send_documents.assert_not_called()

    def test_preview_failure_reports_localized_retry_guidance(self):
        tweet = {
            "id": "123",
            "text": "video",
            "author": {"name": "Author", "screen_name": "author"},
            "media": {
                "all": [{
                    "type": "video",
                    "url": "https://video.twimg.com/a.mp4",
                }]
            },
        }
        with tempfile.TemporaryDirectory() as temporary:
            media = Path(temporary) / "video.mp4"
            media.write_bytes(b"video")
            with patch.object(bot, "TMP_DIR", Path(temporary)), patch.object(
                bot, "fetch_fxtwitter", return_value=tweet
            ), patch.object(
                bot, "download_fxtwitter_media", return_value=([media], 0)
            ), bot.language_scope("en"):
                store = bot.ACLStore(Path(temporary) / "acl.json", 100)
                store.set_language(100, "en")
                api = MagicMock()
                api.send_previews.side_effect = RuntimeError("connection failed")
                service = bot.Bot(api, store)
                service.process_url(
                    100, 10, 100, "https://x.com/author/status/123"
                )

            fallback = api.send_message.call_args.args[1]
            self.assertIn("media preview", fallback.lower())
            self.assertIn("try again later", fallback.lower())
            api.send_documents.assert_called_once_with(100, [media], tweet_id="123")

    def test_owner_keeps_cookie_access_when_regular_cookie_access_is_off(self):
        tweet = {
            "id": "123",
            "text": "owner test",
            "author": {"name": "Owner", "screen_name": "owner"},
            "media": {"all": []},
        }
        with tempfile.TemporaryDirectory() as temporary, patch.object(
            bot, "TMP_DIR", Path(temporary)
        ), patch.object(
            bot, "fetch_fxtwitter", return_value=tweet
        ), patch.object(
            bot, "download_media", return_value=([], "", False)
        ) as downloader, patch.object(
            bot, "download_fxtwitter_media", return_value=([], 0)
        ):
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            store.toggle_ordinary_user_cookies(100)
            service = bot.Bot(MagicMock(), store)

            service.process_url(100, 10, 100, "https://x.com/owner/status/123")

            downloader.assert_called_once_with(
                "https://x.com/owner/status/123", ANY, allow_cookies=True
            )

    def test_media_group_caption_has_no_counter(self):
        with tempfile.TemporaryDirectory() as temporary:
            first = Path(temporary) / "first.jpg"
            second = Path(temporary) / "second.jpg"
            first.write_bytes(b"one")
            second.write_bytes(b"two")
            api = bot.TelegramAPI("12345678:test-token-value-for-unit-tests")
            api.call = MagicMock()
            api.send_previews(100, [first, second], "tweet text")
            method, data, _ = api.call.call_args.args
            media = json.loads(data["media"])
            self.assertEqual(method, "sendMediaGroup")
            self.assertEqual(media[0]["caption"], "tweet text")
            self.assertNotIn("/2", data["media"])

    def test_media_group_forwards_html_caption_parse_mode(self):
        with tempfile.TemporaryDirectory() as temporary:
            first = Path(temporary) / "first.jpg"
            second = Path(temporary) / "second.jpg"
            first.write_bytes(b"one")
            second.write_bytes(b"two")
            api = bot.TelegramAPI("12345678:test-token-value-for-unit-tests")
            api.call = MagicMock()
            api.send_previews(
                100, [first, second], '<a href="https://x.com/a">A</a>',
                parse_mode="HTML",
            )
            _, data, _ = api.call.call_args.args
            media = json.loads(data["media"])
            self.assertEqual(media[0]["parse_mode"], "HTML")

    def test_large_post_sends_ordered_previews_and_originals_without_repeating_caption(self):
        with tempfile.TemporaryDirectory() as temporary, patch.object(
            bot, "video_dimensions", return_value=(1280, 720)
        ):
            directory = Path(temporary)
            filenames = [
                f"123_{index}{'.mp4' if index in {4, 11, 18} else '.jpg'}"
                for index in range(1, 21)
            ]
            for filename in reversed(filenames):
                (directory / filename).write_bytes(filename.encode())
            (directory / "123_21.jpg").write_bytes(b"outside post limit")
            paths, rejected = bot.trim_files(bot.media_files(directory))
            self.assertEqual([path.name for path in paths], filenames)
            self.assertEqual(rejected, [])
            caption = "<b>Post text</b>"

            for count in (10, 11, 12, 20):
                with self.subTest(count=count):
                    api = bot.TelegramAPI("YOUR_API_TOKEN")
                    uploads = []

                    def send(method, data, files, **_options):
                        media = json.loads(data["media"]) if "media" in data else None
                        uploads.append((method, data, media, [
                            (filename, handle.read()) for filename, handle in files.values()
                        ]))
                        return [{"message_id": 1}] * len(media) if media is not None else {"message_id": 1}

                    api.call = send
                    results = api.send_previews(
                        100, paths[:count], caption, parse_mode="HTML",
                        tweet_id="123", has_spoiler=True,
                    )
                    api.send_documents(100, paths[:count], tweet_id="123")
                    batches = 1 if count == 10 else 2
                    self.assertEqual(len(uploads), 2 * batches)
                    self.assertEqual(len(results), count)
                    previews, originals = uploads[:batches], uploads[batches:]
                    expected = [
                        (f"X_123_{index:02d}{path.suffix}", path.name.encode())
                        for index, path in enumerate(paths[:count], 1)
                    ]
                    for delivery in (previews, originals):
                        self.assertEqual([file for call in delivery for file in call[3]], expected)
                        self.assertEqual([len(call[3]) for call in delivery], [10] + ([count - 10] if batches == 2 else []))
                    self.assertEqual(previews[0][2][0]["caption"], caption)
                    self.assertEqual(previews[0][2][0]["parse_mode"], "HTML")
                    if count == 11:
                        self.assertEqual(previews[1][0], "sendVideo")
                        self.assertEqual(previews[1][1]["caption"], "")
                        self.assertNotIn("parse_mode", previews[1][1])
                        self.assertEqual(previews[1][1]["has_spoiler"], "true")
                        self.assertEqual(originals[1][0], "sendDocument")
                    elif count > 11:
                        self.assertEqual(previews[1][0], "sendMediaGroup")
                        self.assertTrue(all("caption" not in item and "parse_mode" not in item
                                            and item["has_spoiler"] for item in previews[1][2]))
                        self.assertEqual(originals[1][0], "sendMediaGroup")
                    for method, _data, media, _files in originals:
                        if method == "sendMediaGroup":
                            self.assertTrue(all(item["type"] == "document" and "caption" not in item for item in media))

    def test_fxtwitter_keeps_first_twenty_media_in_source_order(self):
        photos = [
            {"type": "photo", "url": f"https://pbs.twimg.com/media/photo{index}.jpg"}
            for index in range(1, 22)
        ]
        media = bot.fxtwitter_media({"media": {"all": photos}})
        self.assertEqual([item["url"] for item in media],
                         [bot.original_photo_url(item["url"]) for item in photos[:20]])

    def test_trim_keeps_original_file(self):
        with tempfile.TemporaryDirectory() as temporary:
            original = Path(temporary) / "original.png"
            original.write_bytes(b"original-media")
            accepted, rejected = bot.trim_files([original])
            self.assertEqual(accepted, [original])
            self.assertEqual(rejected, [])

    def test_video_over_50_mb_is_rejected(self):
        with tempfile.TemporaryDirectory() as temporary, patch.object(
            bot, "MAX_VIDEO_BYTES", 10
        ):
            video = Path(temporary) / "large.mp4"
            video.write_bytes(b"x" * 11)
            accepted, rejected = bot.trim_files([video])
            self.assertEqual(accepted, [])
            self.assertEqual(rejected, [("large.mp4", "video_oversized")])

    def test_document_is_sent_as_uncompressed_file(self):
        with tempfile.TemporaryDirectory() as temporary:
            original = Path(temporary) / "image.jpg"
            original.write_bytes(b"original-media")
            api = bot.TelegramAPI("12345678:test-token-value-for-unit-tests")
            api.call = MagicMock()
            api.send_document(100, original, "original")
            method, data, files = api.call.call_args.args
            self.assertEqual(method, "sendDocument")
            self.assertEqual(data["caption"], "original")
            self.assertIn("document", files)

    def test_multiple_original_images_are_grouped_as_documents(self):
        with tempfile.TemporaryDirectory() as temporary:
            first = Path(temporary) / "first.jpg"
            second = Path(temporary) / "second.png"
            first.write_bytes(b"one")
            second.write_bytes(b"two")
            api = bot.TelegramAPI("12345678:test-token-value-for-unit-tests")
            api.call = MagicMock()
            api.send_documents(100, [first, second])
            method, data, _ = api.call.call_args.args
            media = json.loads(data["media"])
            self.assertEqual(method, "sendMediaGroup")
            self.assertEqual([item["type"] for item in media], ["document", "document"])
            self.assertNotIn("caption", media[0])

    def test_inline_results_use_trusted_media_without_documents(self):
        tweet = {
            "id": "123",
            "url": "https://x.com/example/status/123",
            "text": "tweet text",
            "author": {"name": "Example"},
            "media": {"all": [
                {
                    "type": "photo",
                    "url": "https://pbs.twimg.com/photo.jpg",
                    "width": 1200,
                    "height": 800,
                },
                {
                    "type": "video",
                    "url": "https://video.twimg.com/video.mp4",
                    "thumbnail_url": "https://pbs.twimg.com/video.jpg",
                    "width": 1280,
                    "height": 720,
                },
            ]},
        }
        with patch.object(bot, "fetch_fxtwitter", return_value=tweet), patch.object(
            bot, "remote_media_size", return_value=1024
        ):
            results = bot.build_inline_results(
                "https://x.com/example/status/123", debug=True
            )
        self.assertEqual([item["type"] for item in results], ["photo", "video"])
        self.assertIn("name=large", results[0]["photo_url"])
        self.assertIn("取得方式：FxTwitter Inline", results[0]["caption"])
        self.assertEqual(results[0]["parse_mode"], "HTML")
        self.assertNotIn("document", json.dumps(results))

    def test_inline_result_uses_primary_tweet_instead_of_quote(self):
        root = {
            "id": "111",
            "url": "https://x.com/outer/status/111",
            "text": "outer text",
            "author": {"name": "Outer"},
            "media": {"all": [{
                "type": "photo",
                "url": "https://pbs.twimg.com/outer.jpg",
            }]},
            "quote": {
                "id": "222",
                "text": "quoted text",
                "media": {"all": [{
                    "type": "photo",
                    "url": "https://pbs.twimg.com/quoted.jpg",
                }]},
            },
        }
        with patch.object(bot, "fetch_fxtwitter", return_value=root):
            results = bot.build_inline_results("https://x.com/outer/status/111")
        self.assertEqual(len(results), 1)
        self.assertIn("outer.jpg", results[0]["photo_url"])
        self.assertIn("outer text", results[0]["caption"])
        self.assertNotIn("quoted text", results[0]["caption"])

    def test_inline_video_requires_thumbnail_and_size_within_limit(self):
        tweet = {
            "id": "123",
            "text": "video",
            "media": {"all": [{
                "type": "video",
                "url": "https://video.twimg.com/video.mp4",
                "thumbnail_url": "https://pbs.twimg.com/video.jpg",
            }]},
        }
        with patch.object(bot, "fetch_fxtwitter", return_value=tweet), patch.object(
            bot, "remote_media_size", return_value=bot.MAX_VIDEO_BYTES + 1
        ):
            results = bot.build_inline_results("https://x.com/example/status/123")
        self.assertEqual(results[0]["type"], "article")

    def test_inline_rejects_non_twimg_media_urls(self):
        tweet = {
            "id": "123",
            "text": "unsafe",
            "media": {"all": [{
                "type": "photo",
                "url": "https://example.com/private.jpg",
            }]},
        }
        with patch.object(bot, "fetch_fxtwitter", return_value=tweet):
            results = bot.build_inline_results("https://x.com/example/status/123")
        self.assertEqual(results[0]["type"], "article")


class InlineQueryTests(unittest.TestCase):
    def test_inline_deduplication_uses_configured_quota_day(self):
        for zone, hour in ((bot.timezone.utc, 0), (bot.timezone(bot.timedelta(hours=9)), 6)):
            with self.subTest(zone=zone, hour=hour), tempfile.TemporaryDirectory() as temporary:
                store = bot.ACLStore(Path(temporary) / "acl.json", 100)
                store.set_quota(200, 1)
                service = bot.Bot(MagicMock(), store)
                boundary = datetime(2026, 10, 4, hour, tzinfo=zone).timestamp()
                with patch.object(bot, "BOT_TIMEZONE", zone), patch.object(bot, "DAILY_RESET_HOUR", hour):
                    for now in (boundary - 60, boundary - 50, boundary + 60, boundary + 70):
                        with patch.object(bot.time, "time", return_value=now):
                            self.assertTrue(service.consume_inline_once(200, "https://x.com/example/status/123"))
                            self.assertEqual(store.usage_summary(bot.bot_date()), (1, 1))
                    with patch.object(bot.time, "time", return_value=boundary + 80):
                        self.assertFalse(service.consume_inline_once(200, "https://x.com/example/status/456"))
                service.stop()
                service.inline_executor.shutdown(wait=True)

    def test_inline_api_enables_short_personal_result_caching(self):
        api = bot.TelegramAPI("12345678:test-token-value-for-unit-tests")
        api.call = MagicMock()
        api.answer_inline_query("query-1", [{"type": "article", "id": "one"}])
        method, data = api.call.call_args.args
        self.assertEqual(method, "answerInlineQuery")
        self.assertEqual(data["is_personal"], "true")
        self.assertEqual(data["cache_time"], str(bot.INLINE_CACHE_SECONDS))

    def test_authorized_inline_query_consumes_once_per_url_window(self):
        with tempfile.TemporaryDirectory() as temporary, patch.object(
            bot, "build_inline_results", return_value=[{"type": "article", "id": "one"}]
        ):
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            store.set_quota(200, 50)
            api = MagicMock()
            service = bot.Bot(api, store)
            update = {
                "id": "query-1",
                "from": {"id": 200, "first_name": "User"},
                "query": "https://x.com/example/status/123",
            }
            service.handle_inline_query(update)
            update["id"] = "query-2"
            service.handle_inline_query(update)
            wait_for_inline_idle(service)
            record = next(item for item in store.records() if item["user_id"] == 200)
            self.assertEqual(record["usage_count"], 1)
            self.assertEqual(api.answer_inline_query.call_count, 2)

    def test_inline_result_cache_avoids_duplicate_upstream_fetches(self):
        result = [{"type": "article", "id": "one"}]
        with tempfile.TemporaryDirectory() as temporary, patch.object(
            bot, "build_inline_results", return_value=result
        ) as builder:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            store.set_quota(200, 50)
            api = MagicMock()
            service = bot.Bot(api, store)
            update = {
                "id": "query-1",
                "from": {"id": 200},
                "query": "https://x.com/example/status/123",
            }
            service.handle_inline_query(update)
            wait_for_inline_idle(service)
            update["id"] = "query-2"
            service.handle_inline_query(update)
            wait_for_inline_idle(service)

            builder.assert_called_once()
            self.assertEqual(api.answer_inline_query.call_count, 2)

    def test_unauthorized_inline_query_returns_no_results_without_usage(self):
        with tempfile.TemporaryDirectory() as temporary:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            store.set_language(200, "ja")
            api = MagicMock()
            service = bot.Bot(api, store)
            service.handle_inline_query({
                "id": "query-1",
                "from": {"id": 200, "first_name": "User"},
                "query": "https://x.com/example/status/123",
            })
            self.assertEqual(api.answer_inline_query.call_args.args[1], [])
            self.assertEqual(
                api.answer_inline_query.call_args.args[2]["text"],
                bot.public_text("ja", "inline_apply"),
            )
            record = next(item for item in store.records() if item["user_id"] == 200)
            self.assertEqual(record["usage_count"], 0)

    def test_pause_blocks_ordinary_inline_use_but_not_admin(self):
        with tempfile.TemporaryDirectory() as temporary, patch.object(
            bot, "build_inline_results", return_value=[{"type": "article", "id": "one"}]
        ) as builder:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            store.set_quota(200, 50)
            store.set_quota(300, None)
            store.toggle_external_access(100)
            api = MagicMock()
            service = bot.Bot(api, store)
            service.handle_inline_query({
                "id": "ordinary",
                "from": {"id": 200},
                "query": "https://x.com/example/status/123",
            })
            service.handle_inline_query({
                "id": "admin",
                "from": {"id": 300},
                "query": "https://x.com/example/status/123",
            })
            wait_for_inline_idle(service)
            self.assertEqual(api.answer_inline_query.call_args_list[0].args[1], [])
            builder.assert_called_once()


    def test_inline_video_answers_with_external_media_result(self):
        result = {
            "type": "video",
            "id": "video-one",
            "video_url": "https://video.twimg.com/video.mp4",
        }
        with tempfile.TemporaryDirectory() as temporary, patch.object(
            bot, "build_inline_results", return_value=[result]
        ):
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            store.set_quota(200, 50)
            api = MagicMock()
            service = bot.Bot(api, store)
            service.handle_inline_query({
                "id": "query-video",
                "from": {"id": 200},
                "query": "https://x.com/example/status/123",
            })
            wait_for_inline_idle(service)
            api.answer_inline_query.assert_called_once_with("query-video", [result])


class PerformanceSafetyTests(unittest.TestCase):
    def deploy_script(self) -> Path:
        candidate = Path(__file__).with_name("deploy.sh")
        if candidate.is_file():
            return candidate
        self.skipTest("deployment script is not installed on this host")

    def test_bot_creates_configured_bounded_workers(self):
        with tempfile.TemporaryDirectory() as temporary:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            service = bot.Bot(MagicMock(), store)
            self.assertEqual(len(service.workers), bot.WORKER_COUNT)
            self.assertEqual(
                service.inline_executor._max_workers, bot.INLINE_WORKER_COUNT
            )

    def test_environment_integer_limits_are_bounded_and_invalid_values_default(self):
        with patch.dict(os.environ, {"TEST_LIMIT": "0"}):
            self.assertEqual(bot.env_int("TEST_LIMIT", 12, 1, 100), 1)
        with patch.dict(os.environ, {"TEST_LIMIT": "999"}):
            self.assertEqual(bot.env_int("TEST_LIMIT", 12, 1, 100), 100)
        with patch.dict(os.environ, {"TEST_LIMIT": "invalid"}):
            self.assertEqual(bot.env_int("TEST_LIMIT", 12, 1, 100), 12)

    def test_update_offset_round_trip_is_atomic(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "update-offset.json"
            self.assertEqual(bot.load_update_offset(path), 0)
            bot.save_update_offset(123, path)
            self.assertEqual(bot.load_update_offset(path), 123)
            self.assertEqual(json.loads(path.read_text(encoding="utf-8")), {"offset": 123})

    def test_invalid_update_offset_shape_falls_back_to_zero(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "update-offset.json"
            for invalid in ([], {"offset": True}, {"offset": -1}, {"offset": "12"}):
                path.write_text(json.dumps(invalid), encoding="utf-8")
                with self.assertLogs(bot.LOG, level="ERROR"):
                    self.assertEqual(bot.load_update_offset(path), 0)

    def test_http_session_is_reused_per_thread(self):
        with patch.object(bot, "HTTP_LOCAL", bot.threading.local()):
            first = bot.http_session()
            second = bot.http_session()
        self.assertIs(first, second)
        self.assertEqual(first.headers["User-Agent"], f"{bot.APP_NAME}/{bot.APP_VERSION}")

    def test_telegram_request_error_does_not_expose_token(self):
        token = "12345678:test-token-value-that-must-never-be-logged"
        api = bot.TelegramAPI(token)
        session = MagicMock()
        session.post.side_effect = bot.requests.ConnectionError(
            f"failed URL {api.base}/getUpdates"
        )
        api.local.session = session

        with self.assertRaises(RuntimeError) as raised:
            api.call("getUpdates")

        self.assertNotIn(token, str(raised.exception))
        self.assertIn("ConnectionError", str(raised.exception))

    def test_only_an_unfinished_upload_is_retried_after_a_lost_connection(self):
        completed, connections = [], []

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *_args):
                pass

            def do_POST(self):
                connections.append(self.path)
                self.close_connection = True
                if len(connections) <= server.cut_uploads:
                    # Reset with unread data while the client is still sending.
                    self.rfile.read(1000)
                    self.connection.setsockopt(
                        socket.SOL_SOCKET, socket.SO_LINGER, struct.pack(server.linger, 1, 0))
                    return
                completed.append(self.rfile.read(int(self.headers["Content-Length"])))
                if server.drop_reply:
                    return
                body = b'{"ok": true, "result": {"message_id": 1}}'
                self.send_response(200)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        token = "12345678:test-token-value-for-unit-tests"
        media = os.urandom(24 * 1024 * 1024)
        # cut uploads, reply dropped, sent files -> attempts, complete requests, success
        cases = (
            (1, False, True, 2, 1, True),
            (2, False, True, 2, 0, False),
            (0, True, True, 1, 1, False),
            (0, True, False, 1, 1, False),
        )
        for cut, drop, upload, attempts, complete, succeeds in cases:
            with self.subTest(cut=cut, drop=drop, upload=upload), \
                    ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server, \
                    patch.object(bot.time, "sleep"), self.assertLogs(bot.LOG, "WARNING") as logs:
                bot.LOG.warning("start")
                server.daemon_threads = True
                server.cut_uploads, server.drop_reply = cut, drop
                server.linger = "hh" if os.name == "nt" else "ii"
                completed.clear()
                connections.clear()
                bot.threading.Thread(target=server.serve_forever, daemon=True).start()
                api = bot.TelegramAPI(token)
                api.base = f"http://127.0.0.1:{server.server_port}/bot{token}"
                files = {"video": ("a.mp4", io.BytesIO(media), "video/mp4")} if upload else None
                try:
                    if succeeds:
                        self.assertEqual(api.call("sendVideo", {"chat_id": 100}, files=files), {"message_id": 1})
                        self.assertIn(media, completed[0])
                    else:
                        with self.assertRaisesRegex(RuntimeError, "request failed: ConnectionError <") as raised:
                            api.call("sendVideo" if upload else "sendMessage", {"chat_id": 100}, files=files)
                        self.assertNotIn(token, str(raised.exception))
                        self.assertEqual("bytes" in str(raised.exception), upload)
                    self.assertEqual(len(connections), attempts)
                    self.assertEqual(len(completed), complete)
                    self.assertEqual("cut off; retrying once" in str(logs.output), cut > 0)
                    self.assertNotIn(token, str(logs.output))
                finally:
                    api.session().close()
                    server.shutdown()

    def test_prepare_image_accepts_only_supported_photo_formats(self):
        with tempfile.TemporaryDirectory() as folder, patch.object(bot.LOG, "exception"):
            for name in ("JPEG", "PNG", "WEBP"):
                path = Path(folder) / f"{name}.jpg"
                bot.Image.new("RGB", (3000, 100)).save(path, name)
                self.assertNotEqual(bot.prepare_image(path), path, name)
            for name in ("TIFF", "BMP", "GIF"):
                path = Path(folder) / f"{name}.jpg"
                bot.Image.new("RGB", (3000, 100)).save(path, name)
                self.assertEqual(bot.prepare_image(path), path, name)

    def test_network_error_chain_names_causes_without_their_text(self):
        reset = BrokenPipeError(bot.errno.EPIPE, "secret-token")
        error = bot.requests.ConnectionError(
            bot.requests.packages.urllib3.exceptions.ProtocolError("secret-token", reset))
        self.assertEqual(
            bot.network_error_chain(error), "ConnectionError < ProtocolError < BrokenPipeError[EPIPE]")
        looped = RuntimeError("secret-token")
        looped.args = (looped,)
        self.assertNotIn("secret-token", bot.network_error_chain(looped))

    def test_telegram_429_retries_once_using_retry_after(self):
        api = bot.TelegramAPI("12345678:test-token-value-for-unit-tests")
        limited = MagicMock(status_code=429)
        limited.json.return_value = {
            "ok": False,
            "parameters": {"retry_after": 2},
        }
        successful = MagicMock(status_code=200)
        successful.json.return_value = {
            "ok": True,
            "result": {"message_id": 10},
        }
        session = MagicMock()
        session.post.side_effect = [limited, successful]
        api.local.session = session

        with patch.object(bot.time, "sleep") as sleep:
            result = api.call("sendMessage", {"chat_id": 100, "text": "ok"})

        self.assertEqual(result, {"message_id": 10})
        self.assertEqual(session.post.call_count, 2)
        sleep.assert_called_once_with(2)

    def test_edit_message_ignores_only_message_not_modified(self):
        api = bot.TelegramAPI("12345678:test-token-value-for-unit-tests")
        api.call = MagicMock(
            side_effect=bot.TelegramAPIError(
                "editMessageText", 400, "Bad Request: message is not modified"
            )
        )
        self.assertFalse(api.edit_message(100, 10, "unchanged"))

        api.call.side_effect = bot.TelegramAPIError(
            "editMessageText", 400, "Bad Request: message to edit not found"
        )
        with self.assertRaises(bot.TelegramAPIError):
            api.edit_message(100, 10, "missing")

    def test_telegram_error_description_is_diagnostic_and_token_safe(self):
        token = "12345678:test-token-value-that-must-never-be-logged"
        error = bot.TelegramAPIError(
            "editMessageText",
            400,
            f"Bad Request at https://api.telegram.org/bot{token}/editMessageText",
        )
        self.assertIn("Bad Request", str(error))
        self.assertNotIn(token, str(error))

    def test_telegram_429_does_not_wait_beyond_bounded_limit(self):
        api = bot.TelegramAPI("12345678:test-token-value-for-unit-tests")
        limited = MagicMock(status_code=429)
        limited.json.return_value = {
            "ok": False,
            "parameters": {
                "retry_after": bot.TELEGRAM_RETRY_AFTER_MAX_SECONDS + 1,
            },
        }
        session = MagicMock()
        session.post.return_value = limited
        api.local.session = session

        with patch.object(bot.time, "sleep") as sleep:
            with self.assertRaisesRegex(RuntimeError, "HTTP 429"):
                api.call("sendMessage", {"chat_id": 100, "text": "limited"})

        session.post.assert_called_once()
        sleep.assert_not_called()

    def test_telegram_429_rewinds_files_and_rebuilds_stream_once(self):
        api = bot.TelegramAPI("YOUR_API_TOKEN")
        limited = MagicMock(status_code=429)
        limited.json.return_value = {"ok": False, "parameters": {"retry_after": 1}}
        success = MagicMock(status_code=200)
        success.json.return_value = {"ok": True, "result": {"message_id": 1}}
        bodies = []
        def post(url, data, **kwargs):
            bodies.append(data.to_string())
            return limited if len(bodies) == 1 else success
        session = MagicMock()
        session.post.side_effect = post
        api.local.session = session
        stream = tempfile.TemporaryFile()
        self.addCleanup(stream.close)
        stream.write(b"skip-exact-file-bytes")
        stream.seek(5)
        with patch.object(bot.time, "sleep") as sleep:
            self.assertEqual(api.call("sendDocument", {"chat_id": 100},
                                     {"document": ("file.mp4", stream)}), {"message_id": 1})
        self.assertEqual(len(bodies), 2)
        for body in bodies:
            self.assertIn(b"exact-file-bytes", body)
            self.assertNotIn(b"skip-exact", body)
        sleep.assert_called_once_with(1)

    def test_chat_action_failure_does_not_abort_processing(self):
        api = bot.TelegramAPI("12345678:test-token-value-for-unit-tests")
        api.call = MagicMock(side_effect=RuntimeError("temporary failure"))

        self.assertIsNone(api.send_action(100, "upload_document"))
        api.call.assert_called_once_with(
            "sendChatAction", {"chat_id": 100, "action": "upload_document"}, timeout=(2, 3)
        )

    def test_reply_survives_deleted_original_message(self):
        api = bot.TelegramAPI("12345678:test-token-value-for-unit-tests")
        api.call = MagicMock()
        api.send_message(100, "done", reply_to=42)
        payload = api.call.call_args.args[1]
        self.assertEqual(json.loads(payload["reply_parameters"]), {
            "message_id": 42, "allow_sending_without_reply": True,
        })

    def test_deploy_runs_tests_before_replacing_installed_bot(self):
        script = self.deploy_script().read_text(encoding="utf-8")
        self.assertLess(
            script.index('"$candidate_venv/bin/python" -m unittest -q test_bot.py'),
            script.index('install -o root -g root -m 0755 "$SOURCE_DIR/bot.py"'),
        )
        self.assertLess(
            script.index('"$candidate_venv/bin/python" -m unittest -q test_bot.py'),
            script.index('ln -s "$candidate_venv" "$INSTALL_DIR/venv"'),
        )
        self.assertIn('mv -- "$rollback_dir/venv" "$INSTALL_DIR/venv"', script)
        self.assertNotIn('SYNC_ROLE', script)
        self.assertNotIn('access_sync_endpoint.sh', script)
        self.assertIn('rollback_dir=$(mktemp -d "$INSTALL_DIR/.deploy-rollback.', script)
        self.assertIn("rollback_deploy()", script)
        self.assertIn("trap rollback_deploy ERR", script)
        self.assertIn('chmod 0755 "$candidate_venv"', script)
        self.assertLess(
            script.index('chmod 0755 "$candidate_venv"'),
            script.index('ln -s "$candidate_venv" "$INSTALL_DIR/venv"'),
        )
        self.assertIn('wait_for_readiness\nfi\nsystemctl is-active --quiet "$SERVICE"', script)
        self.assertIn('systemctl show "$SERVICE" -p MainPID --value', script)
        self.assertIn('systemctl is-active --quiet "$SERVICE"', script)

        bash = shutil.which("bash")
        if bash:
            result = subprocess.run(
                [bash, "-n", str(self.deploy_script())],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(result.returncode, 0, result.stderr)

    def test_one_bad_update_does_not_block_following_updates(self):
        with tempfile.TemporaryDirectory() as temporary:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            api = MagicMock()
            api.call.return_value = [{"update_id": 1}, {"update_id": 2}]
            service = bot.Bot(api, store)

            def handle(update):
                if update["update_id"] == 1:
                    raise RuntimeError("bad callback")
                service.stop()

            service.handle_update = MagicMock(side_effect=handle)
            service.maybe_send_daily_report = MagicMock()
            with patch.object(bot, "READY_PATH", Path(temporary) / "ready.json"), \
                 patch.object(bot, "load_update_offset", return_value=0), patch.object(
                bot, "save_update_offset"
            ) as save_offset, patch.object(bot, "cleanup_stale_media"):
                service.start()

            self.assertTrue((Path(temporary) / "ready.json").is_file())
            self.assertEqual(service.handle_update.call_count, 2)
            self.assertEqual(
                [call.args[0] for call in save_offset.call_args_list], [2, 3]
            )


class PublicReleaseLanguageTests(unittest.TestCase):
    def test_regular_user_copy_is_short_and_does_not_expose_implementation_details(self):
        private_terms = ("FxTwitter", "gallery-dl", "yt-dlp", "Cookies", "Netscape", "STATE_DIR",
                         "佇列", "队列", "キュー", "queue", "自動", "自动", "automatically")
        for language, messages in bot.PUBLIC_TEXT.items():
            with self.subTest(language=language):
                self.assertEqual(messages["apply_auto_approved"], messages["approved"])
                self.assertNotIn("50 MB", messages["help_allowed"])
                self.assertIn("Telegram", messages["video_oversized"])
                self.assertIn("50 MB", messages["video_oversized"])
                self.assertNotIn("{names}", messages["images_skipped"])
                self.assertLessEqual(len(messages["help_allowed"]), 260)
                for key, text in messages.items():
                    if key == "start_owner":
                        continue
                    for term in private_terms:
                        self.assertNotIn(term.lower(), text.lower(), (language, key, term))
        api = bot.TelegramAPI("12345678:test-token-value-for-unit-tests")
        api.call = MagicMock()
        api.configure_profile()
        for call in api.call.call_args_list:
            data = call.args[1]
            text = data.get("description") or data["short_description"]
            self.assertLessEqual(len(text), 220)
            for term in private_terms + ("uncompressed", "未壓縮", "未压缩", "インライン"):
                self.assertNotIn(term.lower(), text.lower())

    def test_every_role_can_select_four_languages_and_preferences_survive_restart(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "acl.json"
            store = bot.ACLStore(path, 100)
            store.set_quota(300, None)
            store.set_quota(200, 75)
            store.consume(200)
            api = MagicMock()
            service = bot.Bot(api, store)
            for user_id in (100, 300, 200, 400):
                self.assertEqual(store.language(user_id), "zh")
                for language in ("zh-cn", "zh", "en", "ja"):
                    with self.subTest(user_id=user_id, language=language):
                        callback = {"id": "language", "from": {"id": user_id, "language_code": "zh-hans"},
                                    "message": {"message_id": 1, "chat": {"id": user_id}}}
                        service.handle_callback({**callback, "data": "public:language"})
                        rows = api.edit_message.call_args.args[3]["inline_keyboard"]
                        self.assertEqual([[item["callback_data"] for item in row] for row in rows],
                                         [["lang:zh-cn", "lang:zh"], ["lang:en", "lang:ja"], ["public:main"]])
                        self.assertEqual([item["callback_data"] for row in rows[:2] for item in row if item["text"].startswith("✓ ")],
                                         ["lang:" + store.language(user_id)])
                        service.handle_callback({**callback, "data": "lang:" + language})
                        self.assertEqual(store.language(user_id), language)
                        self.assertEqual(bot.ACLStore(path, 100).language(user_id), language)
                        self.assertEqual(api.answer_callback.call_args.args[1], bot.public_text(language, "language_set"))
                        if store.is_admin(user_id):
                            with bot.language_scope(language):
                                self.assertEqual(api.edit_message.call_args.args[3], bot.owner_keyboard())
                            service.handle_callback({**callback, "data": "nav:help"})
                            with bot.language_scope(language):
                                self.assertEqual(api.edit_message.call_args.args[2], bot.public_help_text(language))
                                self.assertEqual(api.edit_message.call_args.args[3], bot.public_help_keyboard(language))
                store.set_language(user_id, "zh")
            self.assertEqual([store.quota(user_id) for user_id in (100, 300, 200, 400)], [None, None, 75, 0])
            self.assertEqual(store.data["users"]["200"]["usage_count"], 1)
            service.stop()

    def test_default_language_ignores_old_deployment_setting_and_telegram_language(self):
        with tempfile.TemporaryDirectory() as temporary, patch.dict(os.environ, {"OWNER_LANGUAGE": "en"}):
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            store.set_quota(200, None)
            store.observe({"id": 300, "language_code": "zh-hans"})
            self.assertEqual([store.language(user_id) for user_id in (100, 200, 300)], ["zh"] * 3)
            self.assertFalse(hasattr(bot, "OWNER_LANGUAGE"))

    def test_paused_external_access_still_serves_admins_only(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "acl.json"
            path.write_text(json.dumps({"owner_id": 100, "external_access_enabled": False,
                "users": {"100": {"quota": None}, "200": {"quota": None},
                          "300": {"quota": 75}}}), encoding="utf-8")
            before = path.read_bytes()
            bot.ACLStore.read_access_snapshot(path)
            self.assertEqual(path.read_bytes(), before)
            store = bot.ACLStore(path, 100)
            api = MagicMock()
            service = bot.Bot(api, store)
            self.assertTrue(service.can_process(100))
            self.assertTrue(service.can_process(200))
            self.assertFalse(service.can_process(300))
            service.handle_callback({"id": "retired", "data": "managementtoggle:0", "from": {"id": 200},
                                     "message": {"message_id": 1, "chat": {"id": 200}}})
            api.edit_message.assert_not_called()
            self.assertEqual(api.answer_callback.call_args.args[1], bot.admin_text("invalid_action"))
            service.handle_callback({"id": "admin", "data": "nav:users", "from": {"id": 200},
                                     "message": {"message_id": 1, "chat": {"id": 200}}})
            self.assertEqual(api.edit_message.call_args.args[2], "用戶管理")
            self.assertEqual(store.quota(300), 75)
            for language in bot.PUBLIC_TEXT:
                store.set_language(200, language)
                self.assertNotIn("managementtoggle", str(bot.owner_keyboard()))
                for retired in ("管理模式", "管理モード", "Management mode"):
                    self.assertNotIn(retired, service.system_status_text(200))
            service.stop()

    def test_admin_language_changes_are_private_and_do_not_grant_permissions(self):
        with tempfile.TemporaryDirectory() as temporary:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            store.set_quota(200, None)
            api = MagicMock()
            service = bot.Bot(api, store)
            for user_id in (100, 200):
                for data in ("lang:zh-cn", "public:language"):
                    service.handle_callback({"id": "group", "data": data, "from": {"id": user_id},
                                             "message": {"message_id": 1, "chat": {"id": -1000}}})
                    self.assertEqual(store.language(user_id), "zh")
                    self.assertEqual(api.answer_callback.call_args.args[1], bot.admin_text("private_only"))
            service.handle_callback({"id": "ordinary", "data": "lang:zh-cn", "from": {"id": 300},
                                     "message": {"message_id": 1, "chat": {"id": 300}}})
            self.assertEqual(store.language(300), "zh-cn")
            self.assertEqual(store.quota(300), 0)
            self.assertFalse(store.is_admin(300))
            service.handle_callback({"id": "ordinary", "data": "lang:invalid", "from": {"id": 300},
                                     "message": {"message_id": 1, "chat": {"id": 300}}})
            self.assertEqual(store.language(300), "zh-cn")
            self.assertEqual(api.answer_callback.call_args.args[1], bot.public_text("zh-cn", "unsupported_language"))
            service.stop()

    @patch.object(bot, "DAILY_REPORT_HOUR", 22)
    def test_owner_and_admin_runtime_outputs_follow_their_own_language(self):
        with tempfile.TemporaryDirectory() as temporary:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            store.set_quota(200, None)
            store.set_language(200, "en")
            api = MagicMock()
            service = bot.Bot(api, store)
            for language, status, report in (("zh-cn", "运行状态", "每日使用简报"), ("zh", "運行狀態", "每日使用簡報"),
                                               ("en", "Runtime status", "Daily usage report"), ("ja", "稼働状況", "日次利用レポート")):
                store.set_language(100, language)
                service.handle_update({"message": {"message_id": 1, "chat": {"id": 100}, "from": {"id": 100}, "text": "/start"}})
                self.assertEqual(api.send_message.call_args.args[1], bot.public_text(language, "start_owner"))
                service.handle_owner_command(100, 2, 100, "/status", "")
                self.assertIn(status, api.send_message.call_args.args[1])
                service.handle_owner_command(100, 2, 100, "/help", "")
                with bot.language_scope(language):
                    self.assertEqual(api.send_message.call_args.args[1], bot.public_help_text(language))
                service.handle_owner_command(200, 2, 200, "/status", "")
                self.assertIn("Runtime status", api.send_message.call_args.args[1])
                service.maybe_send_daily_report(force=True)
                self.assertIn(report, api.send_message.call_args.args[1])
                self.assertEqual(bot.ui_language(), "zh")
            service.stop()

    def test_concurrent_admin_callbacks_do_not_mix_languages_and_restore_context(self):
        with tempfile.TemporaryDirectory() as temporary:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            store.set_quota(200, None)
            store.set_language(100, "zh-cn")
            store.set_language(200, "en")
            api = MagicMock()
            service = bot.Bot(api, store)
            barrier = bot.threading.Barrier(2)
            original = bot.user_menu_keyboard
            def keyboard(is_owner=False):
                barrier.wait(timeout=3)
                return original(is_owner)
            def callback(user_id):
                service.handle_callback({"id": str(user_id), "data": "nav:users", "from": {"id": user_id},
                                         "message": {"message_id": 1, "chat": {"id": user_id}}})
                self.assertEqual(bot.ui_language(), "zh")
            with patch.object(bot, "user_menu_keyboard", side_effect=keyboard), bot.ThreadPoolExecutor(max_workers=2) as executor:
                futures = [executor.submit(callback, user_id) for user_id in (100, 200)]
                for future in futures:
                    future.result(timeout=5)
            outputs = {call.args[0]: call.args for call in api.edit_message.call_args_list}
            self.assertIn("用户列表", str(outputs[100][3]))
            self.assertIn("Users", str(outputs[200][3]))
            self.assertIn("nav:usercontrols", str(outputs[100][3]))
            self.assertNotIn("nav:usercontrols", str(outputs[200][3]))
            api.edit_message.side_effect = RuntimeError("send failed")
            with bot.language_scope("ja"), self.assertRaises(RuntimeError):
                service.handle_callback({"id": "error", "data": "nav:status", "from": {"id": 100},
                                         "message": {"message_id": 1, "chat": {"id": 100}}})
            self.assertEqual(bot.ui_language(), "zh")
            service.stop()

    def test_inline_cache_keeps_language_specific_results_separate(self):
        with tempfile.TemporaryDirectory() as temporary, patch.object(bot, "build_inline_results", side_effect=lambda url, debug, **_options: [{"id": bot.ui_language()}]) as builder:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            store.add(200)
            store.add(300)
            store.set_language(200, "zh-cn")
            store.set_language(300, "en")
            api = MagicMock()
            service = bot.Bot(api, store)
            for user_id, expected in ((200, "zh-cn"), (300, "en"), (200, "zh-cn")):
                service._process_inline_query(str(user_id), "https://x.com/example/status/123", False, user_id)
                self.assertEqual(api.answer_inline_query.call_args.args[1], [{"id": expected}])
                self.assertEqual(bot.ui_language(), "zh")
            self.assertEqual(builder.call_count, 2)
            service.stop()

    def test_language_navigation_cancels_pending_admin_input_without_changing_quotas(self):
        with tempfile.TemporaryDirectory() as temporary:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            api = MagicMock()
            service = bot.Bot(api, store)
            for data in ("public:language", "lang:zh-cn"):
                service.pending_default_quotas[100] = 100
                service.pending_bulk_quotas[100] = None
                service.pending_user_searches.add(100)
                service.handle_callback({"id": "language", "data": data, "from": {"id": 100},
                                         "message": {"message_id": 1, "chat": {"id": 100}}})
                self.assertNotIn(100, service.pending_default_quotas)
                self.assertNotIn(100, service.pending_bulk_quotas)
                self.assertNotIn(100, service.pending_user_searches)
                self.assertEqual(store.default_daily_limit, 50)
            service.stop()

    def test_optional_contact_is_not_hardcoded(self):
        with patch.object(bot, "OWNER_CONTACT_URL", ""):
            for language in bot.PUBLIC_TEXT:
                self.assertEqual(bot.public_help_text(language), bot.public_text(language, "help_allowed") + "\n\n" + bot.public_text(language, "recent_updates"))
                self.assertEqual(len(bot.public_help_keyboard(language)["inline_keyboard"]), 3)
        with patch.object(bot, "OWNER_CONTACT_URL", 'https://example.com/contact?a=1&b=2'):
            for language in bot.PUBLIC_TEXT:
                self.assertEqual(bot.public_help_keyboard(language)["inline_keyboard"][-1][0]["url"],
                                 'https://example.com/contact?a=1&b=2')
        with patch.object(bot, "OWNER_CONTACT_URL", "javascript:alert(1)"):
            self.assertEqual(bot.public_help_text("en"), bot.public_text("en", "help_allowed") + "\n\n" + bot.public_text("en", "recent_updates"))
            self.assertEqual(len(bot.public_help_keyboard("en")["inline_keyboard"]), 3)

    def test_version_and_translation_catalog_are_complete(self):
        self.assertEqual((Path(__file__).parent / "VERSION").read_text().strip(), bot.APP_VERSION)
        self.assertTrue(all(len(values) == 4 for values in bot.ADMIN_TEXT.values()))
        for key, values in bot.ADMIN_TEXT.items():
            placeholders = [set(bot.re.findall(r"\{([A-Za-z_][A-Za-z0-9_]*)(?::[^{}]+)?\}", value)) for value in values]
            self.assertEqual(placeholders[0], placeholders[1], key)
            self.assertEqual(placeholders[0], placeholders[2], key)
            self.assertEqual(placeholders[0], placeholders[3], key)


class MediaPreferenceTests(unittest.TestCase):
    def test_every_extractor_stage_preserves_sensitive_state_to_preview(self):
        for stage in range(4):
            for sensitive in (True, False):
                with self.subTest(stage=stage, sensitive=sensitive), tempfile.TemporaryDirectory() as temporary:
                    root = Path(temporary)
                    cookies = root / "cookies.txt"
                    cookies.write_text("fixture", encoding="utf-8")
                    store = bot.ACLStore(root / "acl.json", 100)
                    api = MagicMock()
                    api.send_previews.return_value = [{"message_id": 99}]
                    service = bot.Bot(api, store)
                    self.addCleanup(service.stop)
                    commands = []
                    def extract(command, timeout, directory):
                        commands.append(command)
                        if len(commands) == stage + 1:
                            (directory / "123.mp4").write_bytes(b"media")
                            metadata = ({"sensitive": False, "sensitive_flags": ["Nudity"] if sensitive else []}
                                        if stage < 2 else {"age_limit": 18 if sensitive else 0})
                            (directory / "123.mp4.info.json").write_text(json.dumps(metadata), encoding="utf-8")
                        return subprocess.CompletedProcess(command, 0, "")
                    with patch.object(bot, "TMP_DIR", root), patch.object(bot, "COOKIES_PATH", cookies), \
                         patch.object(bot, "fetch_fxtwitter", return_value=None), \
                         patch.object(bot, "fetch_tweet_text", return_value=("Example", "Author", "https://x.com/example")), \
                         patch.object(bot, "run_command", side_effect=extract):
                        service.process_url(100, 7, 100, "https://x.com/example/status/123")
                    self.assertEqual(len(commands), stage + 1)
                    self.assertIn("--write-metadata" if stage < 2 else "--write-info-json", commands[-1])
                    self.assertEqual(api.send_previews.call_args.kwargs.get("has_spoiler", False), sensitive)
                    if sensitive:
                        api.set_reaction.assert_called_once_with(100, 99, "🙈")
                    else:
                        api.set_reaction.assert_not_called()

    def test_ytdlp_keeps_minimal_sensitive_marker_after_quality_temp_cleanup(self):
        import yt_dlp
        from video_downloader import YoutubeDL
        for age in (0, 18):
            with self.subTest(age=age), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                fmt = {"format_id": "video", "url": "https://example.com/media.mp4", "ext": "mp4",
                       "vcodec": "h264", "acodec": "aac"}
                info = {"id": "fixture", "title": "Example", "age_limit": age,
                        "private_note": "not-for-sidecar", "formats": [fmt], **fmt}
                with YoutubeDL({"quiet": True, "writeinfojson": True, "outtmpl": str(root / "%(id)s.%(ext)s")}) as downloader:
                    def downloaded(attempt):
                        path = Path(downloader.prepare_filename(attempt))
                        path.write_bytes(b"media")
                        path.with_suffix(".info.json").write_text(json.dumps(info), encoding="utf-8")
                        attempt["filepath"] = str(path)
                    with patch.object(yt_dlp.YoutubeDL, "process_info", side_effect=downloaded):
                        downloader.process_info(info)
                self.assertFalse(list(root.glob(".video-*")))
                self.assertEqual((root / "fixture.mp4").read_bytes(), b"media")
                marker = json.loads((root / "fixture.mp4.info.json").read_text())
                self.assertEqual(marker, {"age_limit": age})
                self.assertEqual(bot.downloaded_media_sensitive(root), age == 18)

    def test_preferences_are_private_persistent_and_strictly_boolean(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "acl.json"
            store = bot.ACLStore(path, 100)
            store.set_quota(200, 50)
            store.set_quota(300, None)
            for user_id in (100, 200, 300, 400):
                self.assertEqual(store.media_preferences(user_id), bot.MEDIA_PREFERENCES)
                store.toggle_media_preference(user_id, "tweet_link_enabled")
                store.toggle_media_preference(user_id, "spoiler_enabled")
                store.toggle_media_preference(user_id, "originals_enabled")
                store.toggle_media_preference(user_id, "holiday_enabled")
            replacement = bot.ACLStore(path, 100)
            for user_id in (100, 200, 300, 400):
                self.assertEqual(replacement.media_preferences(user_id), {
                    "tweet_link_enabled": False, "spoiler_enabled": False, "originals_enabled": False, "holiday_enabled": False,
                })
            self.assertEqual((replacement.quota(200), replacement.quota(300), replacement.quota(400)), (50, None, 0))
            with self.assertRaises(ValueError):
                replacement.toggle_media_preference(200, "quota")
            for key in bot.MEDIA_PREFERENCES:
                for bad_value in (0, 1, "false", None, []):
                    with self.subTest(key=key, value=bad_value), self.assertRaises(ValueError):
                        validator = bot.ACLStore.__new__(bot.ACLStore)
                        validator._apply_state({"users": {"200": {"user_id": 200, key: bad_value}}}, 1)

    def test_settings_callbacks_update_only_the_sender_and_show_all_four_languages(self):
        with tempfile.TemporaryDirectory() as temporary:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            store.set_quota(200, 50)
            store.set_quota(300, None)
            api = MagicMock()
            service = bot.Bot(api, store)
            self.addCleanup(service.stop)
            for user_id in (100, 200, 300, 400):
                for language in bot.PUBLIC_TEXT:
                    store.set_language(user_id, language)
                    for destination in (*bot.MEDIA_PREFERENCES, "updates", "help"):
                        api.reset_mock()
                        before = store.media_preferences(user_id)
                        service.handle_callback({"id": "settings", "from": {"id": user_id},
                            "data": "public:" + destination,
                            "message": {"message_id": 5, "chat": {"id": user_id}}})
                        after = store.media_preferences(user_id)
                        if destination in bot.MEDIA_PREFERENCES:
                            self.assertEqual(after[destination], not before[destination])
                        text = api.edit_message.call_args.args[2]
                        self.assertEqual(text, bot.public_help_text(language))
                        keyboard = api.edit_message.call_args.args[3]["inline_keyboard"]
                        self.assertEqual([[button["callback_data"] for button in row] for row in keyboard[:2]],
                                         [["public:tweet_link_enabled", "public:originals_enabled"],
                                          ["public:spoiler_enabled", "public:holiday_enabled"]])
                        self.assertIn(bot.public_text(language, "enabled" if after["tweet_link_enabled"] else "disabled"), keyboard[0][0]["text"])
                        self.assertIn(bot.public_text(language, "enabled" if after["spoiler_enabled"] else "disabled"), keyboard[1][0]["text"])
                        self.assertIn(bot.public_text(language, "enabled" if after["holiday_enabled"] else "disabled"), keyboard[1][1]["text"])
                        self.assertNotIn("public:updates", [button["callback_data"] for row in keyboard for button in row if "callback_data" in button])
            self.assertEqual((store.quota(200), store.quota(400)), (50, 0))
            before = store.media_preferences(200)
            service.handle_callback({"id": "group", "from": {"id": 200}, "data": "public:spoiler_enabled",
                "message": {"message_id": 5, "chat": {"id": -100}}})
            self.assertEqual(store.media_preferences(200), before)
            store.set_quota(200, -1)
            service.handle_callback({"id": "banned", "from": {"id": 200}, "data": "public:spoiler_enabled",
                "message": {"message_id": 5, "chat": {"id": 200}}})
            self.assertEqual(store.media_preferences(200), before)

    def test_sensitive_metadata_is_typed_and_extractor_sidecars_are_bounded(self):
        for metadata in ({"possibly_sensitive": True}, {"sensitive": True}, {"age_limit": 18},
                         {"sensitive_flags": ["adult_content"]}, {"sensitive_flags": {"adult_content": True}},
                         {"sensitive_flags": ["Nudity"]}, {"sensitive_flags": ["Violence"]}, {"sensitive_flags": ["Sensitive"]}):
            self.assertTrue(bot.sensitive_metadata(metadata), metadata)
        for metadata in (None, [], {}, {"sensitive": "false"}, {"possibly_sensitive": 1},
                         {"age_limit": True}, {"sensitive_flags": "false"}, {"sensitive_flags": {"adult_content": False}}):
            self.assertFalse(bot.sensitive_metadata(metadata), metadata)
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            (directory / "bad.json").write_text("{", encoding="utf-8")
            (directory / "large.json").write_bytes(b" " * 1_048_577)
            self.assertFalse(bot.downloaded_media_sensitive(directory))
            (directory / "post.mp4.info.json").write_text('{"age_limit":18}', encoding="utf-8")
            self.assertTrue(bot.downloaded_media_sensitive(directory))
            cached = [directory / ".cache" / f"{index}.json" for index in range(20)]
            with patch.object(Path, "rglob", return_value=iter(cached + [directory / "post.mp4.info.json"])):
                self.assertTrue(bot.downloaded_media_sensitive(directory))
            self.assertEqual(bot.media_files(directory), [])

    def test_native_spoilers_cover_each_preview_without_changing_originals(self):
        with tempfile.TemporaryDirectory() as temporary, patch.object(bot, "video_dimensions", return_value=(480, 270)):
            paths = [Path(temporary) / name for name in ("photo.jpg", "video.mp4", "animation.gif")]
            for path in paths:
                path.write_bytes(b"original")
            api = bot.TelegramAPI("YOUR_API_TOKEN")
            api.call = MagicMock(return_value={"message_id": 9})
            for path in paths:
                api.send_previews(200, [path], "caption", has_spoiler=True)
                self.assertEqual(api.call.call_args.args[1]["has_spoiler"], "true")
                api.send_previews(200, [path], "caption")
                self.assertNotIn("has_spoiler", api.call.call_args.args[1])
            api.call.return_value = [{"message_id": 10}, {"message_id": 11}]
            api.send_previews(200, paths[:2], "caption", has_spoiler=True)
            self.assertTrue(all(item["has_spoiler"] for item in json.loads(api.call.call_args.args[1]["media"])))
            api.send_documents(200, paths[:2])
            self.assertTrue(all("has_spoiler" not in item for item in json.loads(api.call.call_args.args[1]["media"])))
            self.assertTrue(all(path.read_bytes() == b"original" for path in paths))


    def test_sensitive_delivery_uses_preferences_and_reacts_only_to_preview(self):
        for sensitive, spoiler, originals, holiday in ((s, p, o, h) for s in (True, False) for p in (True, False)
                                                       for o in (True, False) for h in (True, False)):
            with self.subTest(sensitive=sensitive, spoiler=spoiler, originals=originals, holiday=holiday), tempfile.TemporaryDirectory() as temporary:
                directory = Path(temporary)
                media = directory / "photo.jpg"
                media.write_bytes(b"original")
                store = bot.ACLStore(directory / "acl.json", 100)
                if not spoiler:
                    store.toggle_media_preference(100, "spoiler_enabled")
                if not originals:
                    store.toggle_media_preference(100, "originals_enabled")
                if not holiday:
                    store.toggle_media_preference(100, "holiday_enabled")
                job = [100, 7, 100, "https://x.com/example/status/123"]
                store.data["pending_jobs"]["100:7"] = job
                api = MagicMock()
                api.send_previews.return_value = [{"message_id": 99}]
                service = bot.Bot(api, store)
                self.addCleanup(service.stop)
                tweet = {"id": "123", "text": "example", "possibly_sensitive": sensitive,
                         "media": {"all": [{"type": "photo", "url": "https://pbs.twimg.com/media/source.jpg"}]}}
                with patch.object(bot, "TMP_DIR", directory), patch.object(bot, "fetch_fxtwitter", return_value=tweet), \
                     patch.object(bot, "download_fxtwitter_media", return_value=([media], 0)), \
                     patch.object(bot, "prepare_image", side_effect=lambda path: path):
                    service.process_url(*job)
                self.assertEqual(api.send_previews.call_args.kwargs.get("has_spoiler", False), sensitive and spoiler)
                if sensitive:
                    api.set_reaction.assert_called_once_with(100, 99, "🙈")
                else:
                    api.set_reaction.assert_not_called()
                self.assertEqual(api.send_documents.call_count, int(originals))
                if originals:
                    api.send_documents.assert_called_once_with(100, [media], tweet_id="123")
                self.assertEqual(store.job_stage(100, 7), "documents")
                self.assertEqual(store.data["users"]["100"].get("usage_count", 0), 0)

    def test_fallback_sensitive_metadata_and_disabled_originals_preserve_limit_notices(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            media = directory / "source.mp4"
            media.write_bytes(b"source")
            store = bot.ACLStore(directory / "acl.json", 100)
            store.toggle_media_preference(100, "originals_enabled")
            api = MagicMock()
            api.send_previews.return_value = [{"message_id": 99}]
            service = bot.Bot(api, store)
            self.addCleanup(service.stop)
            def download(_url, folder, **_kwargs):
                (folder / "source.info.json").write_text('{"sensitive":true}', encoding="utf-8")
                return [media], "gallery-dl", False
            with patch.object(bot, "TMP_DIR", directory), patch.object(bot, "fetch_fxtwitter", return_value=None), \
                 patch.object(bot, "fetch_tweet_text", return_value=("example", "Author", "https://x.com/example")), \
                 patch.object(bot, "download_media", side_effect=download), \
                 patch.object(bot, "trim_files", return_value=([media], [("oversized.mp4", "video_oversized")])):
                service.process_url(100, 7, 100, "https://x.com/example/status/123")
            self.assertTrue(api.send_previews.call_args.kwargs["has_spoiler"])
            api.set_reaction.assert_called_once_with(100, 99, "🙈")
            api.send_documents.assert_not_called()
            self.assertTrue(any("50 MB" in call.args[1] for call in api.send_message.call_args_list))

    def test_preview_link_toggle_preserves_author_link_and_originals(self):
        url = "https://x.com/example/status/123"
        tweet = {"id": "123", "text": "Example text", "author": {"name": "Author", "screen_name": "example"},
                 "media": {"all": [{"type": "photo", "url": "https://pbs.twimg.com/media/source.jpg"}]}}
        for show_link in (True, False):
            with self.subTest(show_link=show_link), tempfile.TemporaryDirectory() as temporary:
                directory = Path(temporary)
                media = directory / "photo.jpg"
                bot.Image.new("RGB", (2, 2)).save(media)
                store = bot.ACLStore(directory / "acl.json", 100)
                if not show_link:
                    store.toggle_media_preference(100, "tweet_link_enabled")
                api = MagicMock()
                service = bot.Bot(api, store)
                self.addCleanup(service.stop)
                with patch.object(bot, "TMP_DIR", directory), patch.object(bot, "fetch_fxtwitter", return_value=tweet), \
                     patch.object(bot, "download_fxtwitter_media", return_value=([media], 0)):
                    service.process_url(100, 7, 100, url)
                caption = api.send_previews.call_args.args[2]
                self.assertEqual(url in caption, show_link)
                self.assertIn('<a href="https://x.com/example">Author</a>:', caption)
                self.assertIn("Example text", caption)
                api.send_documents.assert_called_once_with(100, [media], tweet_id="123")
        self.assertEqual(bot.tweet_html("", "", "", "", 4096), "X/Twitter")
        for language in bot.PUBLIC_TEXT:
            with bot.language_scope(language):
                caption = bot.media_caption("Author", "https://x.com/example", "x" * 2000, "", True, "FxTwitter", limit=1024)
                self.assertIn('href="https://x.com/example"', caption)
                self.assertLessEqual(len(bot.re.sub(r"<[^>]+>", "", caption)), 1024)

    def test_inline_links_and_cache_follow_link_preference(self):
        url = "https://x.com/example/status/123"
        tweet = {"id": "123", "text": "Example text", "author": {"name": "Author", "screen_name": "example"},
                 "media": {"all": [{"type": "photo", "url": "https://pbs.twimg.com/media/source.jpg"}]}}
        with patch.object(bot, "fetch_fxtwitter", return_value=tweet):
            shown = bot.build_inline_results(url)[0]
            hidden = bot.build_inline_results(url, tweet_link_enabled=False)[0]
            self.assertNotEqual(shown["id"], hidden["id"])
            self.assertIn(url, shown["caption"])
            self.assertNotIn(url, hidden["caption"])
            self.assertIn('href="https://x.com/example"', hidden["caption"])
            tweet["possibly_sensitive"] = True
            covered = bot.build_inline_results(url, tweet_link_enabled=False)[0]
            self.assertNotIn(url, covered["input_message_content"]["message_text"])
            self.assertNotIn("thumbnail_url", covered)
            tweet.clear()
            tweet.update({"id": "123", "text": "Text only", "author": {"name": "Author", "screen_name": "example"}})
            article = bot.build_inline_results(url, tweet_link_enabled=False)[0]
            self.assertNotIn(url, article["input_message_content"]["message_text"])
            self.assertTrue(article["input_message_content"]["disable_web_page_preview"])
        with tempfile.TemporaryDirectory() as temporary, patch.object(bot, "INLINE_CACHE_SECONDS", 60):
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            service = bot.Bot(MagicMock(), store)
            self.addCleanup(service.stop)
            with patch.object(bot, "build_inline_results", side_effect=lambda *_args, **options: [{"link": options["tweet_link_enabled"]}]) as build:
                service._process_inline_query("one", url, False, 100)
                store.toggle_media_preference(100, "tweet_link_enabled")
                service._process_inline_query("two", url, False, 100)
                store.toggle_media_preference(100, "tweet_link_enabled")
                service._process_inline_query("three", url, False, 100)
                self.assertEqual(build.call_count, 2)
                self.assertEqual([call.args[1][0]["link"] for call in service.api.answer_inline_query.call_args_list], [True, False, True])

    def test_inline_sensitive_results_do_not_expose_thumbnails_and_cache_tracks_setting(self):
        tweet = {"id": "123", "text": "example", "possibly_sensitive": True,
                 "media": {"all": [{"type": "photo", "url": "https://pbs.twimg.com/media/source.jpg"}]}}
        url = "https://x.com/example/status/123"
        with patch.object(bot, "fetch_fxtwitter", return_value=tweet):
            covered = bot.build_inline_results(url)
            self.assertEqual(covered[0]["type"], "article")
            self.assertNotIn("thumbnail_url", covered[0])
            content = covered[0]["input_message_content"]
            self.assertTrue(content["disable_web_page_preview"])
            self.assertTrue(content["message_text"].startswith("<tg-spoiler>"))
            self.assertEqual(bot.build_inline_results(url, spoiler_enabled=False)[0]["type"], "photo")
        with tempfile.TemporaryDirectory() as temporary, patch.object(bot, "INLINE_CACHE_SECONDS", 60):
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            store.set_quota(200, 50)
            service = bot.Bot(MagicMock(), store)
            self.addCleanup(service.stop)
            with patch.object(bot, "build_inline_results", side_effect=lambda *_args, **kwargs: [{"covered": kwargs["spoiler_enabled"]}]) as build:
                service._process_inline_query("one", url, False, 200)
                store.toggle_media_preference(200, "spoiler_enabled")
                service._process_inline_query("two", url, False, 200)
                store.toggle_media_preference(200, "spoiler_enabled")
                service._process_inline_query("three", url, False, 200)
                self.assertEqual(build.call_count, 2)
                responses = service.api.answer_inline_query.call_args_list
                self.assertEqual([call.args[1][0]["covered"] for call in responses], [True, False, True])


class InputURLTests(unittest.TestCase):
    def test_only_first_post_id_is_kept_and_all_suffixes_are_dropped(self):
        expected = "https://x.com/example/status/123"
        for source in (
            "https://x.com/example/status/123?s=46&t=tracking",
            "https://twitter.com/example/status/123/photo/1?utm_source=share#tracking",
            "https://www.x.com/example/status/123/video/2#tracking",
            "分享 https://x.com/example/status/123?redirect=https://x.com/other/status/999",
            "https://x.com/example/status/123 https://x.com/other/status/999",
        ):
            with self.subTest(source=source):
                self.assertEqual(bot.normalize_status_url(source), expected)
        for source in ("https://x.com.evil.example/example/status/123", "https://example.com/example/status/123",
                       "https://x.com/example/status/" + "1" * 26):
            self.assertIsNone(bot.normalize_status_url(source))
        session = MagicMock()
        session.get.return_value.json.return_value = {"tweet": {"id": "123"}}
        with patch.object(bot, "http_session", return_value=session):
            bot.fetch_fxtwitter("https://x.com/example/status/123?s=46&t=tracking")
        self.assertEqual(session.get.call_args.args[0], "https://api.fxtwitter.com/i/status/123")

    def test_input_and_inline_use_clean_url_and_tracking_variants_deduplicate(self):
        canonical = "https://x.com/example/status/123"
        with tempfile.TemporaryDirectory() as temporary:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            store.add(200)
            service = bot.Bot(MagicMock(), store)
            self.addCleanup(service.stop)
            with patch.object(bot, "media_disk_available", return_value=True):
                for message_id, suffix in ((1, "?s=46&t=one"), (2, "/video/1?utm_source=two")):
                    service.handle_update({"message": {"message_id": message_id, "from": {"id": 200},
                        "chat": {"id": 200}, "text": canonical + suffix + " https://x.com/other/status/999"}})
            self.assertEqual(service.jobs.qsize(), 1)
            self.assertEqual(store.data["users"]["200"]["usage_count"], 1)
            self.assertEqual(store.data["pending_jobs"]["200:1"][3], canonical)
            with patch.object(bot, "build_inline_results", return_value=[]) as build:
                service.handle_inline_query({"id": "url-test", "from": {"id": 100},
                    "query": canonical + "/photo/1?s=46&t=tracking"})
                wait_for_inline_idle(service, 3)
                self.assertEqual(build.call_args.args[0], canonical)


class HolidayReactionTests(unittest.TestCase):
    def test_utc_holiday_days_languages_and_off_switch(self):
        cases = [
            ("2026-01-01", None, "🎉"), ("2026-04-05", None, "🎉"),
            ("2027-03-28", None, "🎉"), ("2026-10-31", None, "🎃"),
            ("2026-12-25", None, "🎄"), ("2026-02-17", {"zh-cn", "zh"}, "🎉"),
            ("2027-02-06", {"zh-cn", "zh"}, "🎉"),
            ("2024-02-09", {"zh-cn", "zh"}, "🎉"), ("2024-02-10", {"zh-cn", "zh"}, "🎉"),
            ("2024-02-08", set(), "👀"), ("2024-02-11", set(), "👀"),
            ("2025-01-28", set(), "👀"), ("2025-01-29", {"zh-cn", "zh"}, "🎉"),
            ("2026-02-16", set(), "👀"), ("2026-03-18", set(), "👀"),
            ("2026-09-25", set(), "👀"),
            ("2026-07-07", set(), "👀"), ("2026-11-26", set(), "👀"),
            ("2027-11-25", set(), "👀"), ("2026-11-01", set(), "👀"),
            ("2100-02-09", set(), "👀"),
        ]
        # Both the server timezone and quota-day offset must be irrelevant.
        with patch.object(bot, "BOT_TIMEZONE", bot.timezone(bot.timedelta(hours=9))), \
             patch.object(bot, "DAILY_RESET_HOUR", 12):
            for day, languages, emoji in cases:
                for language in bot.PUBLIC_TEXT:
                    expected = emoji if languages is None or language in languages else "👀"
                    for clock in ("00:00:00", "23:59:59"):
                        instant = datetime.fromisoformat(f"{day}T{clock}+00:00").timestamp()
                        with self.subTest(day=day, language=language, clock=clock):
                            self.assertEqual(bot.processing_reaction(language, timestamp=instant), expected)
                            self.assertEqual(bot.processing_reaction(language, False, instant), "👀")
            for instant, expected in (("2026-12-24T23:59:59+00:00", "👀"),
                                      ("2026-12-26T00:00:00+00:00", "👀")):
                self.assertEqual(bot.processing_reaction("zh", timestamp=datetime.fromisoformat(instant).timestamp()), expected)
        self.assertEqual(bot.easter_date(2000).isoformat(), "2000-04-23")
        self.assertEqual(bot.easter_date(2100).isoformat(), "2100-03-28")
        # Windows fromtimestamp does not support negative Unix timestamps.
        with patch.object(bot, "datetime") as calendar:
            for day, expected in ((30, "👀"), (31, "🎉")):
                calendar.fromtimestamp.return_value = datetime(1900, 1, day, tzinfo=bot.timezone.utc)
                self.assertEqual(bot.processing_reaction("zh"), expected)

    def test_holiday_reaction_is_only_on_accepted_input_and_keeps_cleanup(self):
        with tempfile.TemporaryDirectory() as temporary:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            store.add(200)
            api = MagicMock()
            service = bot.Bot(api, store)
            self.addCleanup(service.stop)
            instant = datetime.fromisoformat("2026-12-25T00:00:00+00:00").timestamp()
            update = {"message": {"message_id": 42, "from": {"id": 200}, "chat": {"id": 200},
                                  "text": "https://x.com/example/status/123"}}
            with patch.object(bot.time, "time", return_value=instant), \
                 patch.object(bot, "media_disk_available", return_value=True):
                service.handle_update(update)
                service.handle_update(update)
                api.set_reaction.assert_called_once_with(200, 42, "🎄")
                service.process_url = MagicMock()
                service.worker.start()
                try:
                    deadline = bot.time.monotonic() + 3
                    while service.jobs.unfinished_tasks and bot.time.monotonic() < deadline:
                        bot.time.sleep(0.01)
                    self.assertEqual(service.jobs.unfinished_tasks, 0)
                finally:
                    service.stop()
                    service.worker.join(2)
                self.assertEqual(api.set_reaction.call_args_list[-1].args, (200, 42))
                self.assertFalse(store.data["pending_jobs"])


class DeliveryOptimizationTests(unittest.TestCase):
    def test_upload_deadline_scales_with_body_within_caller_timeout(self):
        self.assertEqual(bot.upload_deadline_seconds(b"form"), bot.NETWORK_TIMEOUT_SECONDS)
        self.assertEqual(bot.upload_deadline_seconds(None), bot.NETWORK_TIMEOUT_SECONDS)
        self.assertEqual(bot.upload_deadline_seconds(MagicMock(len=10 ** 10)), bot.UPLOAD_TIMEOUT_MAX_SECONDS)
        captured = []
        real_deadline = bot.RequestDeadline

        def spy(seconds):
            captured.append(seconds)
            return real_deadline(seconds)

        cases = [
            (MagicMock(len=50_000_000), (15, 240), 60 + 50_000_000 / bot.UPLOAD_MIN_BYTES_PER_SECOND),
            (MagicMock(len=10 ** 9), (15, 180), 195),
            ("chat_id=1", (10, 70), bot.NETWORK_TIMEOUT_SECONDS),
        ]
        with patch.object(bot, "RequestDeadline", side_effect=spy), \
             patch.object(bot.requests.adapters.HTTPAdapter, "send", return_value=MagicMock()):
            for body, timeout, expected in cases:
                bot.DeadlineAdapter().send(MagicMock(body=body), timeout=timeout)
        self.assertEqual(len(captured), 3)
        for seconds, (_body, _timeout, expected) in zip(captured, cases):
            self.assertAlmostEqual(seconds, expected)

    def test_acl_save_revalidates_only_text_it_did_not_write(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "acl.json"
            store = bot.ACLStore(path, 100)
            store.add(200)
            original = bot.ACLStore._apply_state
            with patch.object(bot.ACLStore, "_apply_state", autospec=True, side_effect=original) as validate:
                store.set_quota(200, 7)
                store.set_quota(200, 8)
                self.assertEqual(validate.call_count, 0)
                external = json.loads(path.read_text(encoding="utf-8"))
                external["users"]["200"]["quota"] = 9
                path.write_text(json.dumps(external), encoding="utf-8")
                store.set_quota(200, 10)
                self.assertEqual(validate.call_count, 1)
            self.assertEqual(json.loads(store.backup_path.read_text(encoding="utf-8")), external)
            self.assertEqual(bot.ACLStore(path, 100).quota(200), 10)

    def test_upload_retries_once_only_when_telegram_sent_nothing(self):
        def failure(item):
            response = MagicMock(status_code=400)
            response.json.return_value = {
                "ok": False, "error_code": 400,
                "description": f'Bad Request: failed to send message #{item} with the error message '
                               '"Internal Server Error during file upload"',
            }
            return response

        success = MagicMock(status_code=200)
        success.json.return_value = {"ok": True, "result": [{"message_id": 1}]}
        for item, retried in ((1, True), (2, False), (10, False)):
            with self.subTest(item=item):
                api = bot.TelegramAPI("123:test")
                session = MagicMock()
                session.post.side_effect = [failure(item), success]
                with patch.object(api, "session", return_value=session), patch.object(bot.time, "sleep"):
                    files = {"media0": ("a.jpg", io.BytesIO(b"image"))}
                    if retried:
                        with self.assertLogs(bot.LOG, level="WARNING"):
                            result = api.call("sendMediaGroup", {"chat_id": 1, "media": "[]"}, files)
                        self.assertEqual(result, [{"message_id": 1}])
                    else:
                        with self.assertRaises(bot.TelegramAPIError):
                            api.call("sendMediaGroup", {"chat_id": 1, "media": "[]"}, files)
                self.assertEqual(session.post.call_count, 2 if retried else 1)
        api = bot.TelegramAPI("123:test")
        session = MagicMock()
        session.post.side_effect = [failure(1), success]
        with patch.object(api, "session", return_value=session), self.assertRaises(bot.TelegramAPIError):
            api.call("sendMessage", {"chat_id": 1, "text": "no upload, no retry"})
        self.assertEqual(session.post.call_count, 1)

    def test_dns_answers_are_reused_briefly_and_failures_are_not(self):
        bot.DNS_CACHE.clear()
        self.addCleanup(bot.DNS_CACHE.clear)
        answer = "import json,sys; json.load(sys.stdin); print(json.dumps(['127.0.0.1']))"
        deadline = bot.RequestDeadline(30)
        self.addCleanup(deadline.close)
        with patch.object(bot, "DNS_LOOKUP_SCRIPT", answer), \
             patch.object(bot.subprocess, "Popen", wraps=bot.subprocess.Popen) as popen:
            self.assertEqual(bot.resolve_addresses("cache.invalid", 443, deadline), ["127.0.0.1"])
            self.assertEqual(bot.resolve_addresses("cache.invalid", 443, deadline), ["127.0.0.1"])
            self.assertEqual(popen.call_count, 1)
            bot.DNS_CACHE[("cache.invalid", 443)] = (0, ["127.0.0.1"])
            bot.resolve_addresses("cache.invalid", 443, deadline)
            self.assertEqual(popen.call_count, 2)
        with patch.object(bot, "DNS_LOOKUP_SCRIPT", "raise SystemExit(1)"), self.assertRaises(OSError):
            bot.resolve_addresses("failed.invalid", 443, deadline)
        self.assertNotIn(("failed.invalid", 443), bot.DNS_CACHE)

    def test_video_dimensions_probe_each_file_version_once(self):
        bot.VIDEO_DIMENSION_CACHE.clear()
        self.addCleanup(bot.VIDEO_DIMENSION_CACHE.clear)
        with tempfile.TemporaryDirectory() as temporary, \
             patch.object(bot, "probe_video_dimensions", return_value=(640, 360)) as probe:
            path = Path(temporary) / "video.mp4"
            path.write_bytes(b"video")
            self.assertEqual(bot.video_dimensions(path), (640, 360))
            self.assertEqual(bot.video_dimensions(path), (640, 360))
            self.assertEqual(probe.call_count, 1)
            path.write_bytes(b"other video")
            bot.video_dimensions(path)
            self.assertEqual(probe.call_count, 2)
            self.assertIsNone(bot.video_dimensions(Path(temporary) / "missing.mp4"))
            self.assertEqual(probe.call_count, 2)

    def test_prepare_image_shrinks_noisy_photo_until_it_fits(self):
        from PIL import Image
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "noise.png"
            source = Image.frombytes("RGB", (2400, 1800), os.urandom(2400 * 1800 * 3))
            source.save(path)
            expected = source.copy()
            expected.thumbnail((1600, 1600))
            buffer = io.BytesIO()
            expected.save(buffer, "JPEG", quality=60, optimize=True)
            limit = int(buffer.tell() * 1.1)
            with patch.object(bot, "PHOTO_MAX_BYTES", limit):
                prepared = bot.prepare_image(path)
            self.assertEqual(prepared.suffix, ".jpg")
            self.assertLessEqual(prepared.stat().st_size, limit)
            with Image.open(prepared) as image:
                self.assertLessEqual(max(image.size), 1600)

    def test_inline_translations_cover_all_languages(self):
        import ast
        languages = set(bot.PUBLIC_TEXT)
        tree = ast.parse(Path(bot.__file__).read_text(encoding="utf-8"))
        checked = 0
        for node in ast.walk(tree):
            if not isinstance(node, ast.Dict) or not all(isinstance(key, ast.Constant) for key in node.keys):
                continue
            keys = {key.value for key in node.keys}
            # Only English and Japanese have their own duration format; the
            # ordinary-user label falls back to admin_text for other languages.
            # Bot command menus are keyed by Telegram language_code, with "" as default.
            if keys & languages and "zh" in keys and keys != {"zh", "zh-cn"} and "" not in keys:
                checked += 1
                self.assertEqual(keys, languages, f"bot.py:{node.lineno}")
        self.assertGreater(checked, 30)

    def test_preview_photos_are_capped_at_telegram_storage_size(self):
        from PIL import Image
        with tempfile.TemporaryDirectory() as temporary:
            for size, expected in (((8192, 5464), (2560, 1707)), ((3000, 2000), (2560, 1707)), ((2560, 1000), None)):
                with self.subTest(size=size):
                    path = Path(temporary) / f"{size[0]}x{size[1]}.jpg"
                    Image.new("RGB", size, "white").save(path, "JPEG")
                    prepared = bot.prepare_image(path)
                    if expected is None:
                        self.assertEqual(prepared, path)
                        continue
                    self.assertNotEqual(prepared, path)
                    with Image.open(prepared) as image:
                        self.assertLessEqual(max(image.size), bot.PREVIEW_MAX_SIDE)
                        self.assertAlmostEqual(image.size[1], expected[1], delta=2)
                    self.assertEqual(path.read_bytes()[:2], b"\xff\xd8")  # The original stays untouched.

    def test_chat_action_does_not_delay_media_job(self):
        with tempfile.TemporaryDirectory() as temporary:
            store = bot.ACLStore(Path(temporary) / "acl.json", 100)
            api = MagicMock()
            started = bot.threading.Event()
            release = bot.threading.Event()

            def slow_action(*_args):
                started.set()
                release.wait(5)
                raise OSError("unexpected failure")

            api.send_action.side_effect = slow_action
            service = bot.Bot(api, store)
            self.addCleanup(service.action_executor.shutdown, wait=True)
            begin = bot.time.monotonic()
            service.send_action_later(100, "upload_document")
            self.assertLess(bot.time.monotonic() - begin, 1)
            self.assertTrue(started.wait(5))
            with self.assertLogs(bot.LOG, level="WARNING"):
                release.set()
                service.action_executor.shutdown(wait=True)
            api.send_action.assert_called_once_with(100, "upload_document")
            service.send_action_later(100, "upload_document")  # Ignored after shutdown.

    def test_sent_file_ids_require_one_clear_id_per_item(self):
        paths = [Path("a.jpg"), Path("b.mp4"), Path("c.gif")]
        messages = [{"photo": [{"file_id": "small"}, {"file_id": "large"}]},
                    {"video": {"file_id": "video"}}, {"animation": {"file_id": "animation"}}]
        self.assertEqual(bot.sent_file_ids(messages, paths, document=False), ["large", "video", "animation"])
        self.assertEqual(bot.sent_file_ids([{"document": {"file_id": "doc"}}], paths[:1], document=True), ["doc"])
        self.assertIsNone(bot.sent_file_ids(messages[:2], paths, document=False))
        self.assertIsNone(bot.sent_file_ids([{"animation": {"file_id": "x"}}], paths[1:2], document=False))
        self.assertIsNone(bot.sent_file_ids([{"photo": []}], paths[:1], document=False))
        self.assertIsNone(bot.sent_file_ids(MagicMock(), paths, document=False))

    def test_cached_media_is_sent_by_file_id_without_uploading(self):
        api = bot.TelegramAPI("123:test")
        with patch.object(api, "call", return_value=[{"message_id": 1}, {"message_id": 2}]) as call:
            api.send_previews(5, [bot.CachedMedia("photo-id", ".jpg"), bot.CachedMedia("video-id", ".mp4")],
                              "caption", tweet_id="123", has_spoiler=True)
            method, data, files = call.call_args.args
            self.assertEqual((method, files), ("sendMediaGroup", {}))
            media = json.loads(data["media"])
            self.assertEqual([item["media"] for item in media], ["photo-id", "video-id"])
            self.assertTrue(all(item["has_spoiler"] for item in media))
            self.assertEqual(media[0]["caption"], "caption")
            call.reset_mock()
            call.return_value = {"message_id": 3}
            api.send_previews(5, [bot.CachedMedia("single", ".mp4")], "caption", has_spoiler=True)
            self.assertEqual(call.call_args.args[0], "sendVideo")
            self.assertEqual(call.call_args.args[1]["video"], "single")
            self.assertEqual(call.call_args.args[1]["has_spoiler"], "true")
            self.assertEqual(len(call.call_args.args), 2)
            call.return_value = {"message_id": 4}
            self.assertEqual(api.send_documents(5, [bot.CachedMedia("doc", ".jpg")]), [{"message_id": 4}])
            self.assertEqual(call.call_args.args, ("sendDocument", {"chat_id": 5, "caption": "", "document": "doc"}))

    def test_repeated_post_reuses_file_ids_and_falls_back_when_they_fail(self):
        with tempfile.TemporaryDirectory() as folder, patch.object(bot, "media_disk_available", return_value=True):
            root = Path(folder)
            store = bot.ACLStore(root / "acl.json", 100)
            store.add(200)
            store.add(300)
            tweet = {"id": "123", "text": "example", "possibly_sensitive": True, "media": {"all": [
                {"type": "photo", "url": "https://pbs.twimg.com/one.jpg"},
                {"type": "photo", "url": "https://pbs.twimg.com/two.jpg"}]}}
            downloads = []

            def download(_tweet, directory, **_options):
                downloads.append(directory)
                paths = [directory / f"fxtwitter_{index}.jpg" for index in (1, 2)]
                for path in paths:
                    path.write_bytes(path.name.encode())
                return paths, 0

            def sent(kind):
                def send(_chat, batch, *args, **options):
                    return [{"message_id": index + 1, kind: [{"file_id": f"{kind}-{index}"}] if kind == "photo"
                             else {"file_id": f"{kind}-{index}"}} for index, _path in enumerate(batch)]
                return send

            api = MagicMock()
            api.send_previews.side_effect = sent("photo")
            api.send_documents.side_effect = sent("document")
            service = bot.Bot(api, store)
            self.addCleanup(service.stop)
            with patch.object(bot, "TMP_DIR", root), patch.object(bot, "fetch_fxtwitter", return_value=tweet), \
                 patch.object(bot, "download_fxtwitter_media", side_effect=download), \
                 patch.object(bot, "prepare_image", side_effect=lambda path: path):
                service.process_url(200, 1, 200, "https://x.com/example/status/123")
                self.assertEqual(len(downloads), 1)
                self.assertIsInstance(api.send_previews.call_args.args[1][0], Path)
                api.reset_mock()
                service.process_url(300, 2, 300, "https://x.com/example/status/123")
                self.assertEqual(len(downloads), 1)
                previews = api.send_previews.call_args.args[1]
                self.assertEqual(previews, [bot.CachedMedia("photo-0", ".jpg"), bot.CachedMedia("photo-1", ".jpg")])
                self.assertTrue(api.send_previews.call_args.kwargs["has_spoiler"])
                self.assertEqual(api.send_documents.call_args.args[1],
                                 [bot.CachedMedia("document-0", ".jpg"), bot.CachedMedia("document-1", ".jpg")])
                api.set_reaction.assert_called_with(300, 1, "🙈")
                api.send_message.assert_not_called()

                api.reset_mock()
                uploads = []

                def reject_cached(_chat, batch, *args, **options):
                    uploads.append(batch)
                    if isinstance(batch[0], bot.CachedMedia):
                        raise bot.TelegramAPIError("sendMediaGroup", 400, "wrong file identifier")
                    return sent("photo")(_chat, batch)

                api.send_previews.side_effect = reject_cached
                with self.assertLogs(bot.LOG, level="WARNING"):
                    service.process_url(300, 3, 300, "https://x.com/example/status/123")
                self.assertEqual(len(downloads), 2)
                self.assertIsInstance(uploads[0][0], bot.CachedMedia)
                self.assertIsInstance(uploads[1][0], Path)
                api.send_message.assert_not_called()
                self.assertIsInstance(api.send_documents.call_args.args[1][0], Path)
            store.set_quota(300, 0)
            self.assertFalse(service.can_process(300))

    def test_original_documents_skip_videos_only(self):
        paths = [Path("a.jpg"), Path("b.MP4"), Path("c.mov"), Path("d.m4v"), Path("e.png"), Path("f.gif")]
        self.assertEqual(bot.original_documents(paths), [Path("a.jpg"), Path("e.png"), Path("f.gif")])

    def test_video_originals_are_not_uploaded_twice_fresh_or_cached(self):
        def sent(kind_for):
            def send(_chat, batch, *args, **options):
                results = []
                for index, path in enumerate(batch):
                    kind = kind_for(path)
                    file_id = {"file_id": f"{kind}-{index}"}
                    results.append({"message_id": index + 1, kind: [file_id] if kind == "photo" else file_id})
                return results
            return send

        preview_kind = sent(lambda path: "video" if path.suffix == ".mp4" else "photo")
        cases = (
            ("video only", [("video", "mp4")], 0),
            ("mixed", [("photo", "jpg"), ("video", "mp4")], 1),
        )
        for name, media, document_count in cases:
            with self.subTest(name), tempfile.TemporaryDirectory() as folder, \
                    patch.object(bot, "media_disk_available", return_value=True):
                root = Path(folder)
                store = bot.ACLStore(root / "acl.json", 100)
                store.add(200)
                store.add(300)
                tweet = {"id": "123", "text": "example", "media": {"all": [
                    {"type": kind, "url": f"https://video.twimg.com/{index}.{suffix}"}
                    for index, (kind, suffix) in enumerate(media)]}}
                downloads = []

                def download(_tweet, directory, **_options):
                    paths = [directory / f"fxtwitter_{index}.{suffix}" for index, (_kind, suffix) in enumerate(media)]
                    for path in paths:
                        path.write_bytes(path.name.encode())
                    downloads.append(paths)
                    return paths, 0

                api = MagicMock()
                api.send_previews.side_effect = preview_kind
                api.send_documents.side_effect = sent(lambda _path: "document")
                service = bot.Bot(api, store)
                self.addCleanup(service.stop)
                with patch.object(bot, "TMP_DIR", root), patch.object(bot, "fetch_fxtwitter", return_value=tweet), \
                     patch.object(bot, "download_fxtwitter_media", side_effect=download), \
                     patch.object(bot, "prepare_image", side_effect=lambda path: path), \
                     patch.object(bot, "download_media", return_value=([], "", False)), \
                     patch.object(bot, "run_command") as command, \
                     patch.object(bot, "video_dimensions", return_value=(100, 100)):
                    store.data["pending_jobs"]["200:1"] = [200, 1, 200, "https://x.com/example/status/123"]
                    service.process_url(200, 1, 200, "https://x.com/example/status/123")
                    self.assertEqual(api.send_previews.call_args.args[1], downloads[0])
                    if document_count:
                        api.send_documents.assert_called_once_with(200, downloads[0][:1], tweet_id="123")
                    else:
                        api.send_documents.assert_not_called()
                    self.assertEqual(store.job_stage(200, 1), "documents")
                    self.assertEqual(len(service.media_cache["123"]["documents"]), document_count)

                    api.reset_mock()
                    service.process_url(300, 2, 300, "https://x.com/example/status/123")
                    self.assertEqual(len(downloads), 1)
                    self.assertTrue(all(isinstance(item, bot.CachedMedia)
                                        for item in api.send_previews.call_args.args[1]))
                    if document_count:
                        self.assertEqual(api.send_documents.call_args.args[1],
                                         [bot.CachedMedia("document-0", ".jpg")])
                    else:
                        api.send_documents.assert_not_called()
                    api.send_message.assert_not_called()
                command.assert_not_called()

    def test_failed_preview_still_sends_video_as_document(self):
        with tempfile.TemporaryDirectory() as folder, patch.object(bot, "media_disk_available", return_value=True):
            root = Path(folder)
            store = bot.ACLStore(root / "acl.json", 100)
            photo, video = root / "photo.jpg", root / "video.mp4"
            for path in (photo, video):
                path.write_bytes(path.name.encode())
            tweet = {"id": "123", "text": "example", "media": {"all": [
                {"type": "photo", "url": "https://pbs.twimg.com/photo.jpg"},
                {"type": "video", "url": "https://video.twimg.com/video.mp4"}]}}
            api = MagicMock()
            api.send_previews.side_effect = RuntimeError("rejected")
            service = bot.Bot(api, store)
            self.addCleanup(service.stop)
            with patch.object(bot, "TMP_DIR", root), patch.object(bot, "fetch_fxtwitter", return_value=tweet), \
                 patch.object(bot, "download_fxtwitter_media", return_value=([photo, video], 0)), \
                 patch.object(bot, "prepare_image", side_effect=lambda path: path), \
                 patch.object(bot, "download_media", return_value=([], "", False)), \
                 patch.object(bot, "run_command") as command, \
                 self.assertLogs(bot.LOG, level="ERROR"):
                service.process_url(100, 1, 100, "https://x.com/example/status/123")
            api.send_documents.assert_called_once_with(100, [photo, video], tweet_id="123")
            command.assert_not_called()


if __name__ == "__main__":
    unittest.main()
