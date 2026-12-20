# /// script
# dependencies = ["requests", "httpx", "mcp==2.3.0", "confluent-kafka>=2.6", "pyotp"]
# ///
"""Invitations end to end (docs/onboarding.md): a workspace admin invites a new email, the
invitee signs in with the one-time temporary password (no mail yet), sets a password, 2FA and
their name, and lands in the workspace as a guest viewer. Cleans up after itself.

    uv run tests/invite_flow.py
"""
import html, re, secrets, sys, requests, pyotp
sys.path.insert(0, str(__import__("pathlib").Path(__file__).parent))
from studio_e2e import Ctx, STUDIO, KC, kc_admin
def ok(label, cond, detail=""):
    print(("✓ " if cond else "✗ ") + label + ("" if cond else f"  [{str(detail)[:300]}]"))
    if not cond: raise SystemExit(1)
c = Ctx(True)
c.login(c.s, f"{STUDIO}/login", c.user)
H = {"Origin": STUDIO, "Referer": STUDIO + "/"}
email = f"invitee-{secrets.token_hex(3)}@example.invalid"
r = c.s.post(f"{STUDIO}/workspaces", data={"name": f"Invite test {email[8:14]}"}, headers=H)
pid = re.search(r"/w/([0-9a-f-]{36})", r.url).group(1)
try:
    r = c.s.post(f"{STUDIO}/w/{pid}/members", data={"email": email, "role": "viewer"}, headers=H)
    m = re.search(r"temporary password <code>([^<]+)</code>", r.text)
    ok("workspace admin invites a new email: temporary password shown once (test address: never emailed)", bool(m), re.sub(r"<[^>]+>", " ", r.text)[:300])
    temp = html.unescape(m.group(1))
    ok("...not again on reload", "temporary password" not in c.s.get(r.url).text)
    s = requests.Session()
    page = s.get(f"{STUDIO}/login").text
    action = html.unescape(re.search(r'<form[^>]*id="kc-form-login"[^>]*action="([^"]+)"', page).group(1))
    r = s.post(action, data={"username": email, "password": temp, "credentialId": ""})
    steps = []
    for _ in range(6):                       # Keycloak's required actions, in its own order
        if r.url.startswith(STUDIO):
            break
        form = re.search(r'<form[^>]*action="([^"]+)"', r.text)
        sec = re.search(r'name="totpSecret" value="([^"]+)"', r.text)
        if sec:
            steps.append("2FA")
            r = s.post(html.unescape(form.group(1)),
                       data={"totp": pyotp.TOTP(__import__("base64").b32encode(html.unescape(sec.group(1)).encode()).decode()).now(), "totpSecret": sec.group(1), "userLabel": "test"})
        elif "password-new" in r.text:
            steps.append("password")
            new_pw = secrets.token_urlsafe(16)
            r = s.post(html.unescape(form.group(1)), data={"password-new": new_pw, "password-confirm": new_pw})
        elif 'name="firstName"' in r.text:
            steps.append("name")
            r = s.post(html.unescape(form.group(1)), data={"email": email, "firstName": "Ina", "lastName": "Vitee"})
        else:
            break
    ok(f"invitee had to set up {' and '.join(sorted(steps))} before getting in", {"2FA", "password"} <= set(steps),
       re.sub(r"<[^>]+>", " ", r.text)[:300])
    ok(f"...and lands in the workspace ({r.url.replace(STUDIO, '')[:50]})", r.url.startswith(f"{STUDIO}/w/{pid}"), r.url)
    ok("invitee is a viewer there (no New workspace button: a guest)", "+ New workspace" not in s.get(f"{STUDIO}/").text)
    st = c.s.get(f"{STUDIO}/w/{pid}/settings").text
    ok("listed as a member (viewer)", ("Ina Vitee" in st or email in st) and "viewer" in st, re.sub(r"<[^>]+>", " ", st)[:300])
finally:
    c.s.post(f"{STUDIO}/w/{pid}/delete", headers=H, timeout=600)
    h = kc_admin()
    for u in requests.get(f"{KC}/admin/realms/poldrix/users", params={"email": email, "exact": "true"}, headers=h).json():
        requests.delete(f"{KC}/admin/realms/poldrix/users/{u['id']}", headers=h)
    print("cleaned up")
