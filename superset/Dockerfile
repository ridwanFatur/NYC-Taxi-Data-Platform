FROM apache/superset:6.1.0

# The "lean" image ships without database drivers: add Postgres (metadata + warehouse).
USER root
RUN uv pip install --python /app/.venv/bin/python --no-cache psycopg2-binary
USER superset

COPY --chown=superset superset_config.py /app/pythonpath/superset_config.py
COPY --chown=superset build_dashboard_bundle.py /app/bootstrap/build_dashboard_bundle.py
COPY --chown=superset import_bundle.py /app/bootstrap/import_bundle.py
# Branding: logo mark + login/navbar styling hook (overrides the empty stock template)
COPY --chown=superset branding/brand-mark.svg /app/superset/static/assets/images/brand/brand-mark.svg
COPY --chown=superset branding/head_custom_extra.html /app/superset/templates/head_custom_extra.html
