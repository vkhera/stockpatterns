import json
import os
import random
import re
import shutil
import subprocess
import time
from datetime import datetime
from urllib.request import urlopen

from playwright.sync_api import TimeoutError as PlaywrightTimeoutError
from playwright.sync_api import sync_playwright


LOGIN_URL = 'https://digital.fidelity.com/prgw/digital/signin/retail'
ACTIVITY_URL = 'https://digital.fidelity.com/ftgw/digital/portfolio/activity'
POSITIONS_URL = 'https://digital.fidelity.com/ftgw/digital/portfolio/positions'
LOGOUT_URL = 'https://digital.fidelity.com/prgw/digital/login/full-page?ccview=logout&AuthRedUrl=https://www.fidelity.com/customer-service/customer-logout'
ACTION_DELAY_MS = 4000

BASE_DIR = os.path.dirname(__file__)
OUTPUT_DIR = os.path.join(BASE_DIR, 'output')
ML_CONFIG_PATH = os.path.join(BASE_DIR, 'ml.json')
CLONE_PROFILE_DIR = os.path.join(BASE_DIR, '.chrome_profile_clone')

os.makedirs(OUTPUT_DIR, exist_ok=True)


def _safe_name(name):
    return re.sub(r'[^A-Za-z0-9_.-]+', '_', name)


def _pause(page, reason):
    print(f'Waiting 4s: {reason}')
    page.wait_for_timeout(ACTION_DELAY_MS)


def _load_fidelity_credentials(config_path=ML_CONFIG_PATH):
    with open(config_path, 'r', encoding='utf-8') as file_handle:
        config = json.load(file_handle)

    user = config.get('fd1_usr')
    password = config.get('fd1_plnpswd') or config.get('fd1_pwd')

    if not user:
        raise ValueError('ml.json must contain fd1_usr for Fidelity login.')
    if not password:
        raise ValueError('ml.json must contain fd1_plnpswd (or fd1_pwd) for Fidelity login.')

    return user, password


def _fill_first_visible(page, selectors, value, timeout_ms=2500):
    for selector in selectors:
        locator = page.locator(selector).first
        try:
            locator.wait_for(state='visible', timeout=timeout_ms)
            _pause(page, f'before filling {selector}')
            locator.click(timeout=timeout_ms)
            try:
                locator.press('Control+A', timeout=timeout_ms)
                locator.press('Backspace', timeout=timeout_ms)
            except Exception:
                pass

            for char in value:
                locator.type(char, delay=random.randint(70, 180), timeout=timeout_ms)
                if random.random() < 0.08:
                    page.wait_for_timeout(random.randint(120, 260))

            _pause(page, f'after filling {selector}')
            return True
        except Exception:
            continue
    return False


def _clone_chrome_profile(source_user_data_dir):
    clone_root = CLONE_PROFILE_DIR
    if os.path.isdir(clone_root):
        shutil.rmtree(clone_root, ignore_errors=True)
    os.makedirs(clone_root, exist_ok=True)

    default_src = os.path.join(source_user_data_dir, 'Default')
    default_dst = os.path.join(clone_root, 'Default')
    if not os.path.isdir(default_src):
        raise FileNotFoundError(f'Chrome Default profile not found: {default_src}')

    skip_dir_names = {
        'Cache',
        'Code Cache',
        'GPUCache',
        'GrShaderCache',
        'ShaderCache',
        'Service Worker',
        'OptimizationHints',
        'Crashpad'
    }

    skipped_locked = 0
    for root, dirs, files in os.walk(default_src):
        dirs[:] = [d for d in dirs if d not in skip_dir_names]

        rel_root = os.path.relpath(root, default_src)
        dest_root = default_dst if rel_root == '.' else os.path.join(default_dst, rel_root)
        os.makedirs(dest_root, exist_ok=True)

        for filename in files:
            src_file = os.path.join(root, filename)
            dst_file = os.path.join(dest_root, filename)
            try:
                shutil.copy2(src_file, dst_file)
            except (PermissionError, OSError):
                skipped_locked += 1
                continue

    local_state_src = os.path.join(source_user_data_dir, 'Local State')
    local_state_dst = os.path.join(clone_root, 'Local State')
    if os.path.isfile(local_state_src):
        shutil.copy2(local_state_src, local_state_dst)

    if skipped_locked:
        print(f'Cloned profile with {skipped_locked} locked file(s) skipped.')

    return clone_root


def _resolve_chrome_executable():
    candidates = []
    program_files = os.environ.get('PROGRAMFILES')
    program_files_x86 = os.environ.get('PROGRAMFILES(X86)')
    local_app_data = os.environ.get('LOCALAPPDATA')

    if program_files:
        candidates.append(os.path.join(program_files, 'Google', 'Chrome', 'Application', 'chrome.exe'))
    if program_files_x86:
        candidates.append(os.path.join(program_files_x86, 'Google', 'Chrome', 'Application', 'chrome.exe'))
    if local_app_data:
        candidates.append(os.path.join(local_app_data, 'Google', 'Chrome', 'Application', 'chrome.exe'))

    for candidate in candidates:
        if candidate and os.path.isfile(candidate):
            return candidate
    return r'C:\Program Files\Google\Chrome\Application\chrome.exe'


def _click_first_visible(page, selectors, timeout_ms=3000):
    for selector in selectors:
        locator = page.locator(selector).first
        try:
            locator.wait_for(state='visible', timeout=timeout_ms)
            _pause(page, f'before clicking {selector}')
            locator.click(timeout=timeout_ms)
            _pause(page, f'after clicking {selector}')
            return True
        except Exception:
            continue
    return False


def _human_move_and_click(page, locator, label='target'):
    box = locator.bounding_box()
    if not box:
        return False

    target_x = box['x'] + box['width'] * (0.35 + random.random() * 0.3)
    target_y = box['y'] + box['height'] * (0.35 + random.random() * 0.3)

    # Start slightly away from target and glide in with intermediate stops.
    start_x = max(5, target_x - random.randint(240, 420))
    start_y = max(5, target_y - random.randint(120, 260))
    mid1_x = target_x - random.randint(90, 170)
    mid1_y = target_y - random.randint(40, 110)
    mid2_x = target_x - random.randint(25, 65)
    mid2_y = target_y - random.randint(10, 45)

    print(f'Fidelity login: human-like mouse move to {label}...')
    page.mouse.move(start_x, start_y, steps=random.randint(18, 28))
    page.wait_for_timeout(random.randint(120, 240))
    page.mouse.move(mid1_x, mid1_y, steps=random.randint(20, 36))
    page.wait_for_timeout(random.randint(130, 260))
    page.mouse.move(mid2_x, mid2_y, steps=random.randint(16, 28))
    page.wait_for_timeout(random.randint(100, 220))
    page.mouse.move(target_x, target_y, steps=random.randint(20, 34))
    page.wait_for_timeout(random.randint(120, 260))
    page.mouse.click(target_x, target_y, delay=random.randint(90, 180))
    page.wait_for_timeout(random.randint(120, 240))
    return True


def _attempt_fidelity_login(page, user, password):
    user_selectors = [
        '#dom-username-input',
        'input[name="username"]',
        'input[name*="user" i]',
        'input[id*="user" i]'
    ]
    password_selectors = [
        '#dom-pswd-input',
        'input[name="password"]',
        'input[name*="pass" i]',
        'input[type="password"]'
    ]
    submit_selectors = [
        'button[type="submit"]',
        'input[type="submit"]',
        'button:has-text("Log In")',
        'button:has-text("Sign In")',
        'text=Log In',
        'text=Sign In'
    ]

    print('Fidelity login: filling username...')
    user_ok = _fill_first_visible(page, user_selectors, user)
    print(f'Fidelity login: username filled={user_ok}')

    print('Fidelity login: filling password...')
    pass_ok = _fill_first_visible(page, password_selectors, password)
    print(f'Fidelity login: password filled={pass_ok}')

    if not (user_ok and pass_ok):
        print('Fidelity login: fields not found; use manual login in browser.')
        return False

    clicked = False
    for selector in submit_selectors:
        locator = page.locator(selector).first
        try:
            locator.wait_for(state='visible', timeout=2000)
            _pause(page, f'before moving mouse to {selector}')
            clicked = _human_move_and_click(page, locator, label=selector)
            _pause(page, f'after clicking {selector}')
            if clicked:
                break
        except Exception:
            continue

    print(f'Fidelity login: submit clicked={clicked}')
    if not clicked:
        try:
            _pause(page, 'before Enter key submit fallback')
            page.keyboard.press('Enter')
            print('Fidelity login: used Enter key fallback.')
            _pause(page, 'after Enter key submit fallback')
        except Exception:
            pass
    return True


def _wait_for_manual_login(context, page, timeout_seconds=300):
    deadline = time.time() + timeout_seconds
    while time.time() < deadline:
        pages = []
        try:
            pages.extend(context.pages)
        except Exception:
            pass
        if page is not None and page not in pages:
            pages.append(page)

        for candidate in pages:
            try:
                if candidate.is_closed():
                    continue
                current = (candidate.url or '').lower()
                if 'signin/retail' not in current and 'login/full-page' not in current:
                    print(f'Manual login detected on URL: {candidate.url}')
                    return candidate
            except Exception:
                continue

        # Use whichever page is still live to keep the wait loop stable.
        live_page = None
        for candidate in pages:
            try:
                if not candidate.is_closed():
                    live_page = candidate
                    break
            except Exception:
                continue
        if live_page is not None:
            live_page.wait_for_timeout(1000)
        else:
            time.sleep(1)

    raise TimeoutError('Timed out waiting for manual Fidelity login to complete.')


def _wait_for_activity_ready(page, timeout_seconds=120):
    deadline = time.time() + timeout_seconds
    while time.time() < deadline:
        current = (page.url or '').lower()
        if '/portfolio/activity' in current:
            return
        page.wait_for_timeout(1000)
    raise TimeoutError('Timed out waiting for Fidelity activity page. Complete MFA/login in browser if prompted.')


def _wait_for_positions_ready(page, timeout_seconds=120):
    deadline = time.time() + timeout_seconds
    while time.time() < deadline:
        current = (page.url or '').lower()
        if '/portfolio/positions' in current:
            return
        page.wait_for_timeout(1000)
    raise TimeoutError('Timed out waiting for Fidelity positions page.')


def _download_activity_csv(page, output_name):
    download_selectors = [
        '#kebabmenuitem-download',
        '[aria-label*="Download" i]',
        '[title*="Download" i]',
        'button:has-text("Download")',
        'a:has-text("Download")',
        'text=Download'
    ]

    menu_option_selectors = [
        'text="Download As CSV"',
        'button:has-text("Download As CSV")',
        'a:has-text("Download As CSV")',
        '[role="menuitem"]:has-text("Download As CSV")',
        '[role="option"]:has-text("Download As CSV")',
        'text="Download CSV"',
        '[role="menuitem"]:has-text("Download CSV")',
        'text=CSV'
    ]

    # Fidelity usually shows a menu entry "Download As CSV" after clicking the download icon.
    opened = _click_first_visible(page, download_selectors, timeout_ms=9000)
    if not opened:
        raise RuntimeError('Could not open Fidelity download menu/control.')

    with page.expect_download(timeout=120000) as download_info:
        clicked_option = _click_first_visible(page, menu_option_selectors, timeout_ms=9000)
        if not clicked_option:
            raise RuntimeError('Download menu opened, but "Download As CSV" option was not found.')

    download = download_info.value
    ext = os.path.splitext(download.suggested_filename or '')[1] or '.csv'
    final_path = os.path.join(OUTPUT_DIR, f'{_safe_name(output_name)}{ext}')
    if os.path.exists(final_path):
        os.remove(final_path)
    download.save_as(final_path)
    return final_path


def _download_portfolio_csv(page, output_name):
    menu_open_selectors = [
        '[aria-label*="More" i]',
        '[title*="More" i]',
        '[aria-label*="Options" i]',
        '[title*="Options" i]',
        '[id*="kebab" i]',
        '[class*="kebab" i]',
        'button:has([data-icon="ellipsis-vertical"])',
        'button:has-text("More")',
        'button[aria-haspopup="menu"]'
    ]

    download_option_selectors = [
        'text="Download"',
        'button:has-text("Download")',
        'a:has-text("Download")',
        '[role="menuitem"]:has-text("Download")'
    ]

    opened = _click_first_visible(page, menu_open_selectors, timeout_ms=10000)
    if not opened:
        raise RuntimeError('Could not open Positions menu (3 vertical dots) for portfolio download.')

    with page.expect_download(timeout=120000) as download_info:
        clicked_option = _click_first_visible(page, download_option_selectors, timeout_ms=10000)
        if not clicked_option:
            raise RuntimeError('Positions menu opened, but Download option was not found.')

    download = download_info.value
    ext = os.path.splitext(download.suggested_filename or '')[1] or '.csv'
    final_path = os.path.join(OUTPUT_DIR, f'{_safe_name(output_name)}{ext}')
    if os.path.exists(final_path):
        os.remove(final_path)
    download.save_as(final_path)
    return final_path


def _launch_with_user_chrome_profile(playwright):
    local_app_data = os.environ.get('LOCALAPPDATA')
    if not local_app_data:
        raise EnvironmentError('LOCALAPPDATA is not set, cannot locate Chrome user profile.')

    user_data_dir = os.path.join(local_app_data, 'Google', 'Chrome', 'User Data')
    if not os.path.isdir(user_data_dir):
        raise FileNotFoundError(f'Chrome user data directory not found: {user_data_dir}')

    try:
        print(f'Launching Chrome with real profile: {user_data_dir}')
        context = playwright.chromium.launch_persistent_context(
            user_data_dir=user_data_dir,
            channel='chrome',
            headless=False,
            viewport=None,
            accept_downloads=True,
            args=['--start-maximized', '--profile-directory=Default'],
            timeout=30000
        )
        print('Chrome real-profile context launched.')
    except Exception as exc:
        message = str(exc)
        if (
            'SingletonLock' in message
            or 'process_singleton' in message
            or 'locked' in message.lower()
            or 'TargetClosedError' in message
            or 'exitCode=21' in message
        ):
            print('Direct real-profile launch failed; trying cloned-profile fallback...')
            clone_dir = _clone_chrome_profile(user_data_dir)
            print(f'Launching Chrome with cloned profile: {clone_dir}')
            return playwright.chromium.launch_persistent_context(
                user_data_dir=clone_dir,
                channel='chrome',
                headless=False,
                viewport=None,
                accept_downloads=True,
                args=['--start-maximized', '--profile-directory=Default'],
                timeout=30000
            )
        raise

    return context


def _wait_for_cdp_ready(port=9222, timeout_seconds=20):
    deadline = time.time() + timeout_seconds
    version_url = f'http://127.0.0.1:{port}/json/version'
    while time.time() < deadline:
        try:
            with urlopen(version_url, timeout=1.5) as response:
                if response.status == 200:
                    return True
        except Exception:
            pass
        time.sleep(0.5)
    return False


def _launch_and_connect_cdp(playwright):
    local_app_data = os.environ.get('LOCALAPPDATA')
    if not local_app_data:
        raise EnvironmentError('LOCALAPPDATA is not set, cannot locate Chrome user profile.')

    user_data_dir = os.path.join(local_app_data, 'Google', 'Chrome', 'User Data')
    chrome_exe = _resolve_chrome_executable()

    args = [
        chrome_exe,
        '--remote-debugging-port=9222',
        '--profile-directory=Default',
        '--start-maximized',
        f'--user-data-dir={user_data_dir}',
        'about:blank'
    ]

    print('Launching real Chrome for CDP attach...')
    chrome_proc = subprocess.Popen(args)

    if not _wait_for_cdp_ready(port=9222, timeout_seconds=20):
        raise RuntimeError('CDP endpoint did not become ready on port 9222.')

    browser = playwright.chromium.connect_over_cdp('http://127.0.0.1:9222')
    context = browser.contexts[0] if browser.contexts else browser.new_context(accept_downloads=True)
    if context.pages:
        page = context.pages[0]
    else:
        page = context.new_page()
    return chrome_proc, browser, context, page


def main():
    user, password = _load_fidelity_credentials()
    today = datetime.now().strftime('%d%m%Y')
    activity_output_name = f'Vivek-Fid-Activity-{today}'
    portfolio_output_name = f'Vivek-Fid-Port-{today}'

    with sync_playwright() as p:
        chrome_proc = None
        browser = None

        try:
            chrome_proc, browser, context, page = _launch_and_connect_cdp(p)
        except Exception as cdp_exc:
            print(f'CDP launch failed ({cdp_exc}); trying persistent profile mode...')
            context = _launch_with_user_chrome_profile(p)
            page = context.pages[0] if context.pages else context.new_page()

        try:
            print(f'Opening Fidelity login page: {LOGIN_URL}')
            page.goto(LOGIN_URL, wait_until='domcontentloaded', timeout=60000)
            _pause(page, 'after opening Fidelity login page')

            print('Manual login mode: please sign in yourself in the opened browser window.')
            print('After login (and any verification), the script will continue automatically.')
            page = _wait_for_manual_login(context, page, timeout_seconds=300)
            _pause(page, 'after manual login completion')

            _pause(page, 'before navigating to Fidelity activity page')
            page.goto(ACTIVITY_URL, wait_until='domcontentloaded', timeout=60000)
            _pause(page, 'after opening Fidelity activity page')
            _wait_for_activity_ready(page, timeout_seconds=120)
            _pause(page, 'before clicking download control')

            saved_activity_file = _download_activity_csv(page, activity_output_name)
            print(f'Fidelity activity export saved: {saved_activity_file}')

            _pause(page, 'before navigating to Fidelity positions page')
            page.goto(POSITIONS_URL, wait_until='domcontentloaded', timeout=60000)
            _pause(page, 'after opening Fidelity positions page')
            _wait_for_positions_ready(page, timeout_seconds=120)
            _pause(page, 'before opening positions menu for portfolio download')

            saved_portfolio_file = _download_portfolio_csv(page, portfolio_output_name)
            print(f'Fidelity portfolio export saved: {saved_portfolio_file}')

            _pause(page, 'before navigating to Fidelity logout URL')
            page.goto(LOGOUT_URL, wait_until='domcontentloaded', timeout=60000)
            _pause(page, 'after opening Fidelity logout URL')
            print('Fidelity logout navigation completed.')

        except PlaywrightTimeoutError as exc:
            raise TimeoutError(f'Playwright timeout during Fidelity flow: {exc}') from exc
        finally:
            try:
                context.close()
            except Exception:
                pass
            if browser is not None:
                try:
                    browser.close()
                except Exception:
                    pass
            if chrome_proc is not None:
                try:
                    chrome_proc.terminate()
                except Exception:
                    pass
            if os.path.isdir(CLONE_PROFILE_DIR):
                try:
                    shutil.rmtree(CLONE_PROFILE_DIR, ignore_errors=True)
                    print(f'Cleaned cloned profile directory: {CLONE_PROFILE_DIR}')
                except Exception:
                    pass


if __name__ == '__main__':
    main()
