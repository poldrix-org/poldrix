"""Register (or update) the "Lakehouses" database: Trino over HTTPS, all catalogs
(= every lakehouse SQL endpoint), queried with each viewer's own token."""
import json
import os

from superset.app import create_app

app = create_app()
with app.app_context():
    from superset import db
    from superset.models.core import Database

    domain = os.environ["POLDRIX_DOMAIN"]
    name = "Lakehouses"
    d = db.session.query(Database).filter_by(database_name=name).one_or_none()
    if d is None:
        d = Database(database_name=name)
        db.session.add(d)
    d.set_sqlalchemy_uri(f"trino://trino.{domain}:443/{os.environ.get('DEFAULT_CATALOG', 'lakehouse')}")
    d.expose_in_sqllab = True
    d.allow_run_async = False
    d.allow_ctas = False
    d.allow_cvas = False
    d.allow_dml = False
    d.allow_file_upload = False
    d.impersonate_user = True          # send the viewer's identity + token to Trino
    d.extra = json.dumps({
        "allow_multi_catalog": True,
        "engine_params": {"connect_args": {"http_scheme": "https"}},
        "metadata_params": {},
        "schemas_allowed_for_file_upload": [],
    })
    db.session.commit()
    print(f"poldrix: database {name!r} ready (id {d.id})")

    # poldrix_builder: on top of Gamma, create datasets (and read the database list): only on
    # lakehouses a workspace role grants (catalog_access), Superset checks that on save
    from superset.extensions import security_manager as sm
    builder = sm.find_role("poldrix_builder") or sm.add_role("poldrix_builder")
    for perm, view in (("can_write", "Dataset"), ("can_read", "Dataset"), ("can_duplicate", "Dataset"),
                       ("can_get_or_create_dataset", "Dataset"), ("can_read", "Database")):
        pv = sm.find_permission_view_menu(perm, view)
        if pv is not None:
            sm.add_permission_role(builder, pv)
        else:
            print(f"poldrix: no permission {perm} on {view} in this Superset")
    db.session.commit()
    print("poldrix: role poldrix_builder ready")

    # Earlier deployments gave everyone Alpha (every workspace's datasets, charts and
    # dashboards): replace it with the base roles; workspace roles come from Studio's sync.
    base = [r for r in (sm.find_role(n) for n in ("Gamma", "sql_lab", "poldrix_builder")) if r]
    moved = 0
    for u in db.session.query(sm.user_model).all():
        if any(r.name == "Alpha" for r in u.roles):
            keep = [r for r in u.roles if r.name != "Alpha"]
            u.roles = keep + [r for r in base if r not in keep]
            moved += 1
    db.session.commit()
    print(f"poldrix: {moved} account(s) moved from Alpha to the base roles")
