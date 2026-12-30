"""Superset configuration (loaded from /app/pythonpath)."""

import os

SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]
SQLALCHEMY_DATABASE_URI = os.environ["SUPERSET_METADATA_DB_URI"]

# Local demo: no CSRF hassle for the bootstrap API calls, no example data.
WTF_CSRF_ENABLED = False
TALISMAN_ENABLED = False
SUPERSET_LOAD_EXAMPLES = False

FEATURE_FLAGS = {
    "DASHBOARD_NATIVE_FILTERS": True,
    "DASHBOARD_CROSS_FILTERS": True,
    # Jinja in virtual datasets (the Peak Hours profile applies the Month filter itself)
    "ENABLE_TEMPLATE_PROCESSING": True,
}

# Charts read pre-aggregated marts, so a short cache is plenty.
CACHE_CONFIG = {"CACHE_TYPE": "SimpleCache", "CACHE_DEFAULT_TIMEOUT": 300}
DATA_CACHE_CONFIG = CACHE_CONFIG

# --------------------------------------------------------------------------- look & feel
APP_NAME = "Borough Pulse"
BRAND_LOGO = "/static/assets/images/brand/brand-mark.svg"
FAVICONS = [{"href": BRAND_LOGO, "type": "image/svg+xml"}]

# The NYC Taxi dashboard is the home page: the welcome page (where Superset
# lands after login) redirects to it.
DASHBOARD_HOME = "/superset/dashboard/nyc-taxi/"


def FLASK_APP_MUTATOR(app):  # noqa: N802 - Superset config hook name
    from flask import redirect, request

    @app.before_request
    def _home_is_the_dashboard():
        if request.path.rstrip("/") == "/superset/welcome":
            return redirect(DASHBOARD_HOME)
        return None


# "Borough Pulse" theme: teal accent, indigo data colour, coral highlight;
# Plus Jakarta Sans for text, Space Grotesk for figures (dashboard CSS), IBM Plex Mono for code.
# Light and dark variants; Superset follows the OS preference and users can
# switch from the theme menu in the navbar.
_FONT_URLS = [
    "https://fonts.googleapis.com/css2?family=Plus+Jakarta+Sans:wght@400;500;600;700;800"
    "&family=Space+Grotesk:wght@500;600;700&family=IBM+Plex+Mono:wght@400;500&display=swap",
]
_BASE_TOKENS = {
    "brandAppName": APP_NAME,
    # Logo mark (the wordmark is added by branding/head_custom_extra.html);
    # clicking it opens the dashboard.
    "brandLogoUrl": BRAND_LOGO,
    "brandLogoAlt": APP_NAME,
    "brandLogoHref": DASHBOARD_HOME,
    "brandLogoHeight": "30px",
    "brandLogoMargin": "14px 0",
    "fontUrls": _FONT_URLS,
    "fontFamily": "'Plus Jakarta Sans', Helvetica, Arial, sans-serif",
    "fontFamilyCode": "'IBM Plex Mono', 'JetBrains Mono', monospace",
    "borderRadius": 10,
    "colorSuccess": "#10B981",
    "colorWarning": "#F59E0B",
    "colorError": "#F43F5E",
}
THEME_DEFAULT = {
    "token": {
        **_BASE_TOKENS,
        "colorPrimary": "#0D9488",
        "colorLink": "#4F46E5",
        "colorInfo": "#6366F1",
        "colorBgLayout": "#EEF1F6",
        "colorBgContainer": "#FFFFFF",
        "colorBorderSecondary": "#E3E7EF",
        "colorEditorSelection": "#CCFBF1",
    },
    "algorithm": "default",
}
THEME_DARK = {
    "token": {
        **_BASE_TOKENS,
        "colorPrimary": "#2DD4BF",
        "colorLink": "#A5B4FC",
        "colorInfo": "#818CF8",
        "colorBgLayout": "#080C18",
        "colorBgContainer": "#111829",
        "colorBgElevated": "#172036",
        "colorBorderSecondary": "#1F2A42",
        "colorEditorSelection": "#134E4A",
    },
    "algorithm": "dark",
}

# Categorical palette (readable on both backgrounds) and the heatmap ramp.
EXTRA_CATEGORICAL_COLOR_SCHEMES = [{
    "id": "boroughPulse",
    "label": "Borough Pulse",
    "description": "Indigo / teal / coral / orchid",
    "isDefault": True,
    "colors": ["#6366F1", "#14B8A6", "#F43F5E", "#D946EF", "#94A3B8", "#84CC16", "#3730A3", "#64748B"],
}]
EXTRA_SEQUENTIAL_COLOR_SCHEMES = [{
    "id": "pulseHeat",
    "label": "Pulse Heat (teal to indigo)",
    "description": "",
    "isDiverging": False,
    "isDefault": True,
    "colors": ["#F0FDFA", "#99F6E4", "#2DD4BF", "#6366F1", "#3730A3"],
}]

# Let dashboard markdown use class names, so the header block can be styled by
# the dashboard CSS (no inline styles or scripts are allowed).
HTML_SANITIZATION_SCHEMA_EXTENSIONS = {
    "attributes": {"div": ["className"], "span": ["className"], "p": ["className"]},
}
