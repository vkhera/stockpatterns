import json
import os
import shutil
import subprocess
import tempfile
import time
from datetime import datetime

from cryptography.fernet import Fernet
from playwright.sync_api import sync_playwright


BASE_DIR = os.path.dirname(__file__)
OUTPUT_DIR = os.path.join(BASE_DIR, 'output')
ML_CONFIG_PATH = os.path.join(BASE_DIR, 'ml.json')
DEFAULT_LOGIN_URL = 'https://olui2.fs.ml.com/login/signin.aspx'
DEFAULT_ACTIVITY_URL = 'https://olui2.fs.ml.com/TFPActivity/Activity.aspx'
DEFAULT_DEBUG_PORT = 9222
DEFAULT_DOWNLOADS_DIR = os.path.join(os.path.expanduser('~'), 'Downloads')

os.makedirs(OUTPUT_DIR, exist_ok=True)


class MerrillDownloader:
    def __init__(self, config_path=ML_CONFIG_PATH):
        with open(config_path, 'r', encoding='utf-8') as file_handle:
            config = json.load(file_handle)

        user_id = config.get('user_id') or config.get('username')
        encrypted_password = config.get('password')
        key = config.get('key')
        if not user_id or not encrypted_password or not key:
            raise ValueError('ml.json must contain user_id, password, and key.')

        self.user_id = user_id
        self.password = Fernet(key.encode()).decrypt(encrypted_password.encode()).decode()
        self.login_url = config.get('login_url', DEFAULT_LOGIN_URL)
        self.activity_url = config.get('activity_url', DEFAULT_ACTIVITY_URL)

        self.chrome_path = config.get('chrome_path') or self._detect_chrome_path()
        self.chrome_profile_dir = config.get('chrome_profile_dir', 'Default')
        self.chrome_user_data_dir = config.get('chrome_user_data_dir') or self._default_chrome_user_data_dir()
        self.remote_debugging_port = int(config.get('remote_debugging_port', DEFAULT_DEBUG_PORT))
        self.downloads_dir = config.get('downloads_dir', DEFAULT_DOWNLOADS_DIR)
        self.clone_profile = bool(config.get('clone_profile', True))

    def _detect_chrome_path(self):
        candidates = [
            os.path.join(os.environ.get('PROGRAMFILES', ''), 'Google', 'Chrome', 'Application', 'chrome.exe'),
            os.path.join(os.environ.get('PROGRAMFILES(X86)', ''), 'Google', 'Chrome', 'Application', 'chrome.exe'),
            os.path.join(os.environ.get('LOCALAPPDATA', ''), 'Google', 'Chrome', 'Application', 'chrome.exe')
        ]
        for candidate in candidates:
            if candidate and os.path.exists(candidate):
                return candidate
        raise FileNotFoundError('Could not find chrome.exe. Set chrome_path in ml.json.')

    def _default_chrome_user_data_dir(self):
        return os.path.join(os.environ.get('LOCALAPPDATA', ''), 'Google', 'Chrome', 'User Data')

    def _is_chrome_running(self):
        try:
            result = subprocess.run(
                ['tasklist', '/FI', 'IMAGENAME eq chrome.exe'],
                capture_output=True,
                text=True,
                check=False
            )
            return 'chrome.exe' in result.stdout.lower()
        except Exception:
            return False

    def _copy_profile_tree(self, source_dir, destination_dir):
        os.makedirs(destination_dir, exist_ok=True)
        files_to_copy = [
            'Preferences',
            'Secure Preferences',
            'History',
            'History-journal',
            'Visited Links',
            'Web Data',
            'Web Data-journal',
            'Login Data',
            'Login Data For Account',
            'Login Data-journal',
            'Cookies',
            'Cookies-journal'
        ]
        directories_to_copy = [
            'Network',
            'Sessions',
            'Session Storage',
            'Local Storage',
            'IndexedDB',
            'SharedStorage'
        ]

        for filename in files_to_copy:
            source_path = os.path.join(source_dir, filename)
            destination_path = os.path.join(destination_dir, filename)
            if os.path.exists(source_path):
                shutil.copy2(source_path, destination_path)

        for directory_name in directories_to_copy:
            source_path = os.path.join(source_dir, directory_name)
            destination_path = os.path.join(destination_dir, directory_name)
            if os.path.isdir(source_path):
                shutil.copytree(source_path, destination_path, dirs_exist_ok=True)

    def _prepare_user_data_dir(self):
        profile_path = os.path.join(self.chrome_user_data_dir, self.chrome_profile_dir)
        if not os.path.exists(profile_path):
            raise FileNotFoundError(
                f'Chrome profile directory not found: {profile_path}. '
                'Set chrome_profile_dir or chrome_user_data_dir in ml.json.'
            )

        if not self.clone_profile and not self._is_chrome_running():
            return self.chrome_user_data_dir, None

        temp_root = tempfile.mkdtemp(prefix='merrill_chrome_')
        local_state_path = os.path.join(self.chrome_user_data_dir, 'Local State')
        destination_profile = os.path.join(temp_root, self.chrome_profile_dir)

        print('Cloning your Chrome profile to a temporary directory for this run.')
        self._copy_profile_tree(profile_path, destination_profile)
        if os.path.exists(local_state_path):
            shutil.copy2(local_state_path, os.path.join(temp_root, 'Local State'))
        return temp_root, temp_root

    def _launch_user_chrome(self, user_data_dir):
        if not os.path.exists(user_data_dir):
            raise FileNotFoundError(
                f'Chrome user data directory not found: {user_data_dir}. '
                'Set chrome_user_data_dir in ml.json.'
            )

        command = [
            self.chrome_path,
            f'--remote-debugging-port={self.remote_debugging_port}',
            f'--user-data-dir={user_data_dir}',
            f'--profile-directory={self.chrome_profile_dir}',
            '--new-window',
            self.login_url
        ]
        print('Launching Chrome with your Chrome profile data.')
        return subprocess.Popen(command)

    def _connect_to_user_chrome(self, playwright):
        debugger_url = f'http://127.0.0.1:{self.remote_debugging_port}'
        last_error = None
        for _ in range(12):
            try:
                return playwright.chromium.connect_over_cdp(debugger_url)
            except Exception as exc:
                last_error = exc
                time.sleep(1)
        raise RuntimeError(f'Unable to connect to Chrome debugging endpoint at {debugger_url}: {last_error}')

    def _get_page(self, browser):
        context = browser.contexts[0] if browser.contexts else browser.new_context()
        page = context.pages[0] if context.pages else context.new_page()
        return context, page

    def _record_recent_downloads(self):
        snapshot = {}
        if not os.path.exists(self.downloads_dir):
            return snapshot

        for filename in os.listdir(self.downloads_dir):
            path = os.path.join(self.downloads_dir, filename)
            if os.path.isfile(path):
                try:
                    snapshot[path] = os.path.getmtime(path)
                except OSError:
                    continue
        return snapshot

    def _wait_for_download_file(self, before_snapshot, timeout_seconds=90):
        deadline = time.time() + timeout_seconds
        newest_path = None

        while time.time() < deadline:
            for filename in os.listdir(self.downloads_dir):
                path = os.path.join(self.downloads_dir, filename)
                if not os.path.isfile(path):
                    continue
                if filename.lower().endswith('.crdownload'):
                    continue
                if before_snapshot.get(path) is None or os.path.getmtime(path) > before_snapshot[path]:
                    newest_path = path
            if newest_path:
                return newest_path
            time.sleep(2)

        raise TimeoutError(f'No downloaded file was detected in {self.downloads_dir}.')

    def _move_download_to_output(self, downloaded_path):
        extension = os.path.splitext(downloaded_path)[1] or '.csv'
        filename = f"Merrill_Activity_{datetime.now().strftime('%Y%m%d')}{extension}"
        final_path = os.path.join(OUTPUT_DIR, filename)
        if os.path.exists(final_path):
            os.remove(final_path)
        shutil.move(downloaded_path, final_path)
        print(f'Activity file saved to {final_path}')
        return final_path

    def _try_autofill_login(self, page):
        try:
            # Take a debug screenshot to inspect the login page structure
            debug_screenshot = os.path.join(OUTPUT_DIR, 'merrill_login_debug.png')
            try:
                page.screenshot(path=debug_screenshot, full_page=True)
                print(f'Login page screenshot saved to {debug_screenshot}')
            except Exception as ss_exc:
                print(f'Screenshot failed: {ss_exc}')

            # Log all visible input fields to help identify selectors
            try:
                inputs = page.locator('input').all()
                print(f'Found {len(inputs)} input elements on login page:')
                for inp in inputs:
                    try:
                        attrs = {a: inp.get_attribute(a) for a in ['id', 'name', 'type', 'placeholder', 'autocomplete']}
                        print(f'  input: {attrs}')
                    except Exception:
                        pass
            except Exception as inp_exc:
                print(f'Input enumeration failed: {inp_exc}')

            # Common selector patterns for the Merrill login form
            user_selectors = ['#userid', '#username', 'input[name="userid"]', 'input[name="username"]',
                              'input[type="text"]', 'input[autocomplete="username"]']
            pass_selectors = ['#password', 'input[name="password"]', 'input[type="password"]',
                              'input[autocomplete="current-password"]']

            user_field = None
            for sel in user_selectors:
                try:
                    locator = page.locator(sel).first
                    if locator.is_visible(timeout=2000):
                        user_field = locator
                        break
                except Exception:
                    continue

            pass_field = None
            for sel in pass_selectors:
                try:
                    locator = page.locator(sel).first
                    if locator.is_visible(timeout=2000):
                        pass_field = locator
                        break
                except Exception:
                    continue

            if user_field and pass_field:
                user_field.fill(self.user_id)
                page.wait_for_timeout(500)
                pass_field.fill(self.password)
                page.wait_for_timeout(500)
                # Try clicking a submit/sign-in button
                submit_selectors = [
                    'button[type="submit"]',
                    'input[type="submit"]',
                    'text=Sign In',
                    'text=Log In',
                    'text=Login',
                    '#btnLogin',
                    '#signIn',
                ]
                for sel in submit_selectors:
                    try:
                        btn = page.locator(sel).first
                        if btn.is_visible(timeout=1000):
                            btn.click()
                            print('Auto-filled credentials and submitted login form.')
                            return True
                    except Exception:
                        continue
                # Fallback: press Enter on password field
                pass_field.press('Enter')
                print('Auto-filled credentials and pressed Enter to submit.')
                return True
        except Exception as exc:
            print(f'Auto-fill attempt failed: {exc}')
        return False

    def _open_activity_page(self, page):
        print(f'Opening Merrill login page in your Chrome profile: {self.login_url}')
        page.goto(self.login_url, wait_until='domcontentloaded', timeout=60000)
        page.wait_for_timeout(2000)
        if not self._try_autofill_login(page):
            print('Could not auto-fill credentials. Please log in manually in the Chrome window.')

    def _wait_until_activity_accessible(self, page, timeout_seconds=180):
        deadline = time.time() + timeout_seconds
        last_error = None

        while time.time() < deadline:
            try:
                page.goto(self.activity_url, wait_until='domcontentloaded', timeout=30000)
                page.wait_for_timeout(2500)

                current_url = page.url.lower()
                if 'signin' not in current_url and 'login' not in current_url:
                    print(f'Authenticated session confirmed on: {page.url}')
                    return
            except Exception as exc:
                last_error = exc

            print('Waiting for login or MFA to complete...')
            page.wait_for_timeout(5000)

        raise TimeoutError(f'Unable to reach the Merrill activity page after authentication. Last error: {last_error}')

    def _download_from_activity_page(self, page):
        before_snapshot = self._record_recent_downloads()
        export_selectors = [
            'text=Export',
            'text=Download',
            'text=CSV',
            'button:has-text("Export")',
            'button:has-text("Download")',
            'a:has-text("Export")',
            'a:has-text("Download")',
            '[aria-label*="Export" i]',
            '[aria-label*="Download" i]',
            '[title*="Export" i]',
            '[title*="Download" i]'
        ]

        for selector in export_selectors:
            try:
                page.locator(selector).first.click(timeout=5000)
                page.wait_for_timeout(2000)
                downloaded_path = self._wait_for_download_file(before_snapshot)
                return self._move_download_to_output(downloaded_path)
            except Exception:
                continue

        raise RuntimeError('Could not find a working export/download control on the Merrill activity page.')

    def download_activity_csv(self):
        screenshot_path = os.path.join(
            OUTPUT_DIR,
            f"merrill_error_{datetime.now().strftime('%Y%m%d_%H%M%S')}.png"
        )
        chrome_process = None
        temp_user_data_dir = None

        with sync_playwright() as playwright:
            browser = None
            page = None

            try:
                user_data_dir, temp_user_data_dir = self._prepare_user_data_dir()
                chrome_process = self._launch_user_chrome(user_data_dir)
                browser = self._connect_to_user_chrome(playwright)
                _, page = self._get_page(browser)
                self._open_activity_page(page)
                self._wait_until_activity_accessible(page)
                return self._download_from_activity_page(page)
            except Exception:
                try:
                    if page is not None:
                        page.screenshot(path=screenshot_path, full_page=True)
                    print(f'Saved failure screenshot to {screenshot_path}')
                except Exception:
                    pass
                raise
            finally:
                if browser is not None:
                    browser.close()
                if chrome_process is not None and chrome_process.poll() is None:
                    chrome_process.terminate()
                if temp_user_data_dir and os.path.exists(temp_user_data_dir):
                    shutil.rmtree(temp_user_data_dir, ignore_errors=True)


def main():
    downloader = MerrillDownloader()
    downloader.download_activity_csv()


if __name__ == '__main__':
    main()