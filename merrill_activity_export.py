import json
import os
import re
import time
from datetime import datetime

from cryptography.fernet import Fernet
from playwright.sync_api import TimeoutError as PlaywrightTimeoutError
from playwright.sync_api import sync_playwright


LOGIN_URL = 'https://olui2.fs.ml.com/login/signin.aspx'
ACTIVITY_URL = 'https://olui2.fs.ml.com/TFPActivity/Activity.aspx'
HOLDINGS_URL = 'https://olui2.fs.ml.com/TFPHoldings/HoldingsBySecurity.aspx'
TARGET_ACCOUNT_FRAGMENT = '72x35'

BASE_DIR = os.path.dirname(__file__)
OUTPUT_DIR = os.path.join(BASE_DIR, 'output')
ML_CONFIG_PATH = os.path.join(BASE_DIR, 'ml.json')
os.makedirs(OUTPUT_DIR, exist_ok=True)


def _safe_name(name):
    return re.sub(r'[^A-Za-z0-9_.-]+', '_', name)


def _load_ml_credentials(config_path=ML_CONFIG_PATH):
    with open(config_path, 'r', encoding='utf-8') as file_handle:
        config = json.load(file_handle)

    user_id = config.get('user_id') or config.get('username')
    plain_password = config.get('plain_password')
    enc_password = config.get('password')
    key = config.get('key')
    if not user_id:
        raise ValueError('ml.json must contain user_id.')

    if plain_password:
        password = plain_password
    else:
        if not enc_password or not key:
            raise ValueError('ml.json must contain either plain_password or encrypted password+key.')
        password = Fernet(key.encode()).decrypt(enc_password.encode()).decode()
    login_url = config.get('login_url', LOGIN_URL)
    activity_url = config.get('activity_url', ACTIVITY_URL)
    return user_id, password, login_url, activity_url


def _wait_for_activity_page(page, timeout_seconds=120):
    deadline = time.time() + timeout_seconds
    while time.time() < deadline:
        current = page.url.lower()
        if 'tfpactivity/activity.aspx' in current:
            return
        page.wait_for_timeout(1000)
    raise TimeoutError('Timed out waiting for Merrill Activity page. Please complete login/MFA in the browser.')


def _wait_for_holdings_page(page, timeout_seconds=120):
    deadline = time.time() + timeout_seconds
    while time.time() < deadline:
        current = page.url.lower()
        if 'tfpholdings/holdingsbysecurity.aspx' in current:
            return
        page.wait_for_timeout(1000)
    raise TimeoutError('Timed out waiting for Merrill Holdings page. Please complete login/MFA in the browser.')


def _click_first_visible(page, selectors, timeout_ms=3000):
    for selector in selectors:
        locator = page.locator(selector).first
        try:
            locator.wait_for(state='visible', timeout=timeout_ms)
            locator.click(timeout=timeout_ms)
            return True
        except Exception:
            continue
    return False


def _fill_first_visible(page, selectors, value, timeout_ms=3000):
    for selector in selectors:
        locator = page.locator(selector).first
        try:
            locator.wait_for(state='visible', timeout=timeout_ms)
            locator.fill(value, timeout=timeout_ms)
            return True
        except Exception:
            continue
    return False


def _iter_login_scopes(page):
    # Some Merrill login experiences render inputs in a frame.
    scopes = [page]
    try:
        scopes.extend(page.frames)
    except Exception:
        pass

    seen = set()
    for scope in scopes:
        key = id(scope)
        if key in seen:
            continue
        seen.add(key)
        yield scope


def _fill_first_visible_any_scope(page, selectors, value, timeout_ms=3000):
    for scope in _iter_login_scopes(page):
        if _fill_first_visible(scope, selectors, value, timeout_ms=timeout_ms):
            return True
    return False


def _click_first_visible_any_scope(page, selectors, timeout_ms=3000):
    for scope in _iter_login_scopes(page):
        if _click_first_visible(scope, selectors, timeout_ms=timeout_ms):
            return True
    return False


def _attempt_login(page, user_id, password):
    user_selectors = [
        '#userid',
        'input[name="userid"]',
        'input[name*="user" i]',
        'input[id*="user" i]',
        'input[type="text"]'
    ]
    password_selectors = [
        '#password',
        'input[name="password"]',
        'input[name*="pass" i]',
        'input[id*="pass" i]',
        'input[type="password"]'
    ]
    submit_selectors = [
        'button[type="submit"]',
        'input[type="submit"]',
        '#loginSubmit',
        '#signIn',
        'button:has-text("Log in")',
        'button:has-text("Sign in")',
        'text=Log in',
        'text=Sign in'
    ]

    page.wait_for_timeout(1000)

    print('Login step: locating user field...')
    filled_user = _fill_first_visible_any_scope(page, user_selectors, user_id, timeout_ms=5000)
    print(f'Login step: user field filled={filled_user}')

    print('Login step: locating password field...')
    filled_password = _fill_first_visible_any_scope(page, password_selectors, password, timeout_ms=5000)
    print(f'Login step: password field filled={filled_password}')

    if filled_user and filled_password:
        page.wait_for_timeout(400)
        print('Login step: attempting submit click...')
        clicked = _click_first_visible_any_scope(page, submit_selectors, timeout_ms=3500)
        print(f'Login step: submit clicked={clicked}')
        if not clicked:
            try:
                print('Login step: submit click not found, pressing Enter fallback...')
                page.keyboard.press('Enter')
            except Exception:
                pass
            try:
                # If Enter was swallowed, trigger a form submit from JS as last resort.
                page.evaluate(
                    """
                    () => {
                        const pw = document.querySelector('input[type="password"]');
                        const form = pw ? pw.closest('form') : document.querySelector('form');
                        if (form) {
                            form.requestSubmit ? form.requestSubmit() : form.submit();
                        }
                    }
                    """
                )
            except Exception:
                pass
        page.wait_for_timeout(1200)
        return True

    print('Login step: required fields not found, auto submit skipped.')
    return False


def _save_debug_screenshot(page, label):
    stamp = datetime.now().strftime('%Y%m%d_%H%M%S')
    path = os.path.join(OUTPUT_DIR, f'merrill_debug_{label}_{stamp}.png')
    try:
        page.screenshot(path=path, full_page=True)
        print(f'Debug screenshot: {path}')
    except Exception:
        pass


def _get_live_page(context, page):
    if page is not None:
        try:
            if not page.is_closed():
                return page
        except Exception:
            pass

    for candidate in context.pages:
        try:
            if not candidate.is_closed():
                return candidate
        except Exception:
            continue
    return context.new_page()


def _wait_post_submit(context, page, timeout_seconds=15):
    deadline = time.time() + timeout_seconds
    active_page = page
    while time.time() < deadline:
        active_page = _get_live_page(context, active_page)
        current_url = (active_page.url or '').lower()
        if 'signin.aspx' not in current_url:
            return active_page
        active_page.wait_for_timeout(700)
    return _get_live_page(context, active_page)


def _export_csv(page, output_name):
    export_buttons = [
        'button:has-text("Export")',
        'a:has-text("Export")',
        'text=Export',
        '[aria-label*="Export" i]',
        '[title*="Export" i]'
    ]
    csv_options = [
        'text=CSV',
        'a:has-text("CSV")',
        'button:has-text("CSV")',
        '[role="menuitem"]:has-text("CSV")'
    ]

    with page.expect_download(timeout=30000) as download_info:
        if not _click_first_visible(page, export_buttons, timeout_ms=6000):
            raise RuntimeError('Could not find Export button on Activity page.')
        page.wait_for_timeout(500)
        # If export immediately downloads CSV, this click attempt is harmless.
        _click_first_visible(page, csv_options, timeout_ms=2500)

    download = download_info.value
    ext = os.path.splitext(download.suggested_filename or '')[1] or '.csv'
    final_path = os.path.join(OUTPUT_DIR, f'{_safe_name(output_name)}{ext}')
    if os.path.exists(final_path):
        os.remove(final_path)
    download.save_as(final_path)
    return final_path


def _select_activity_account(page, account_fragment):
    frag = account_fragment.lower()

    select_candidates = [
        'select:near(:text("Activity For"))',
        'label:has-text("Activity For") + select',
        'select[name*="activity" i]',
        'select[id*="activity" i]',
        'select'
    ]

    for selector in select_candidates:
        sel = page.locator(selector).first
        try:
            sel.wait_for(state='visible', timeout=3000)
            option_loc = sel.locator('option')
            options = option_loc.all_inner_texts()
            for option_text in options:
                if frag in option_text.lower():
                    selected = sel.select_option(label=option_text)
                    if not selected:
                        for idx in range(option_loc.count()):
                            option = option_loc.nth(idx)
                            opt_text = (option.inner_text() or '').lower()
                            if frag in opt_text:
                                opt_value = option.get_attribute('value')
                                if opt_value:
                                    sel.select_option(value=opt_value)
                                break
                    page.wait_for_load_state('networkidle', timeout=15000)
                    page.wait_for_timeout(1500)
                    return True
        except Exception:
            continue

    # Custom dropdown fallback
    openers = [
        'text=Activity For',
        '[aria-label*="Activity For" i]',
        '[title*="Activity For" i]'
    ]
    if _click_first_visible(page, openers, timeout_ms=4000):
        comboboxes = [
            '[role="combobox"]',
            'input[aria-label*="Activity For" i]',
            'input[placeholder*="Activity" i]'
        ]
        for combobox_selector in comboboxes:
            cb = page.locator(combobox_selector).first
            try:
                cb.wait_for(state='visible', timeout=1500)
                cb.click(timeout=1500)
                cb.fill(account_fragment, timeout=1500)
                page.keyboard.press('Enter')
                page.wait_for_load_state('networkidle', timeout=15000)
                page.wait_for_timeout(1500)
                return True
            except Exception:
                continue

        option_candidates = [
            f'text=/{account_fragment}/i',
            f'text=/{account_fragment.upper()}/i',
            f'text=/{account_fragment.lower()}/i',
            f'[role="option"]:has-text("{account_fragment}")',
            f'li:has-text("{account_fragment}")'
        ]
        for selector in option_candidates:
            try:
                page.locator(selector).first.click(timeout=4000)
                page.wait_for_load_state('networkidle', timeout=15000)
                page.wait_for_timeout(1500)
                return True
            except Exception:
                continue

    return False


def _manual_account_selection_fallback(page, account_fragment, wait_seconds=25):
    print(
        f'Automatic selection failed. In the browser, set Activity For to account ending {account_fragment}, '
        'then wait for refresh.'
    )
    print(f'Waiting {wait_seconds} seconds before continuing to second export...')
    page.wait_for_timeout(wait_seconds * 1000)


def _navigate_and_export(page, url, output_name, delay_ms=4000):
    print(f'Navigating to {url} ...')
    page.wait_for_timeout(delay_ms)
    page.goto(url, wait_until='domcontentloaded', timeout=60000)
    _wait_for_activity_page(page)
    page.wait_for_timeout(1500)
    saved = _export_csv(page, output_name)
    print(f'Saved: {saved}')
    return saved


def _navigate_and_export_holdings(page, url, output_name, delay_ms=4000):
    print(f'Navigating to {url} ...')
    page.wait_for_timeout(delay_ms)
    page.goto(url, wait_until='domcontentloaded', timeout=60000)
    _wait_for_holdings_page(page)
    page.wait_for_timeout(1500)
    saved = _export_csv(page, output_name)
    print(f'Saved: {saved}')
    return saved


def main():
    today = datetime.now().strftime('%Y%m%d')
    user_id, password, login_url, activity_url = _load_ml_credentials()

    # (prefix, as_cd query param)
    accounts = [
        ('All',       None),
        ('72x35',     '1.1.2.8'),
        ('IRA94178',  '1.1.1.10'),
        ('S90',       '1.1.1.7'),
        ('M20',       '1.1.2.12'),
    ]

    with sync_playwright() as p:
        browser = p.chromium.launch(
            channel='chrome',
            headless=False,
            args=['--start-maximized']
        )
        context = browser.new_context(viewport=None, accept_downloads=True)
        page = context.new_page()

        try:
            print(f'Opening login page: {login_url}')
            page.goto(login_url, wait_until='domcontentloaded', timeout=60000)
            print('Attempting login using credentials from ml.json...')
            auto_submitted = _attempt_login(page, user_id, password)
            if auto_submitted:
                print('Credentials submitted. Waiting for authenticated session...')
            else:
                print('Auto-login fields were not detected. Please login manually in this browser window.')

            page = _wait_post_submit(context, page, timeout_seconds=15)
            page.wait_for_timeout(700)
            print(f'Current URL after submit attempt: {page.url}')

            # 4-second delay after login before first navigation
            print('Waiting 4 seconds after login before first navigation...')
            page.wait_for_timeout(4000)

            page.goto(activity_url, wait_until='domcontentloaded', timeout=60000)
            try:
                _wait_for_activity_page(page)
            except Exception:
                print('First attempt did not reach Activity page. Retrying credential submit once...')
                page = _get_live_page(context, page)
                page.goto(login_url, wait_until='domcontentloaded', timeout=60000)
                retried = _attempt_login(page, user_id, password)
                if retried:
                    page = _wait_post_submit(context, page, timeout_seconds=15)
                page.wait_for_timeout(700)
                print(f'Current URL after retry: {page.url}')
                page.goto(activity_url, wait_until='domcontentloaded', timeout=60000)
                _wait_for_activity_page(page)

            for prefix, as_cd in accounts:
                output_name = f'{prefix}-Merrill_Activity_{today}'
                if as_cd is None:
                    # All-accounts page already loaded; export directly
                    print(f'Activity page loaded. Exporting {output_name}...')
                    saved = _export_csv(page, output_name)
                    print(f'Saved: {saved}')
                else:
                    url = f'{activity_url}?as_cd={as_cd}'
                    _navigate_and_export(page, url, output_name, delay_ms=4000)

            # Holdings export
            print('\nStarting holdings export...')
            page.wait_for_timeout(2000)
            page.goto(HOLDINGS_URL, wait_until='domcontentloaded', timeout=60000)
            _wait_for_holdings_page(page)
            page.wait_for_timeout(1500)

            for prefix, as_cd in accounts:
                output_name = f'{prefix}-Merrill_Holdings_{today}'
                if as_cd is None:
                    # All-accounts holdings page already loaded; export directly
                    print(f'Holdings page loaded. Exporting {output_name}...')
                    saved = _export_csv(page, output_name)
                    print(f'Saved: {saved}')
                else:
                    url = f'{HOLDINGS_URL}?as_cd={as_cd}'
                    _navigate_and_export_holdings(page, url, output_name, delay_ms=4000)

        except PlaywrightTimeoutError as exc:
            _save_debug_screenshot(page, 'playwright_timeout')
            raise TimeoutError(f'Playwright timeout: {exc}') from exc
        except Exception:
            _save_debug_screenshot(page, 'general_error')
            raise
        finally:
            browser.close()


if __name__ == '__main__':
    main()