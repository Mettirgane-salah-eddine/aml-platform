"""Create the Superset read-only role `AnalysteRO` (Alpha minus write/manage perms)
and assign it to user `analyste` if it exists. Run inside the superset container:

    docker cp scripts/make_ro_role.py aml-superset-1:/tmp/make_ro_role.py
    docker exec aml-superset-1 python /tmp/make_ro_role.py

Idempotent. User creation itself stays in create_users.py (host, API).
Transient-state writes (filter state, permalinks, explore formdata, own
profile) are kept so dashboards/charts still render for the analyst.
"""
from superset.app import create_app

KEEP_WRITE_STATE = {
    "can_write on CurrentUserRestApi",
    "can_write on DashboardFilterStateRestApi",
    "can_write on DashboardPermalinkRestApi",
    "can_write on ExploreFormDataRestApi",
    "can_write on ExplorePermalinkRestApi",
}
DROP_PERM_NAMES = {
    "can_create", "can_edit", "can_delete", "can_add", "can_save",
    "can_import_", "can_upload", "can_duplicate", "can_get_or_create_dataset",
    "can_bulk_create", "can_put_chart_customizations", "can_delete_embedded",
    "can_tag", "can_export_streaming_csv",
}
DROP_MENUS = {
    "menu_access on Manage", "menu_access on CSS Templates",
    "menu_access on Themes", "menu_access on Annotation Layers",
    "menu_access on Databases", "menu_access on Plugins",
    "menu_access on Tasks", "menu_access on Tags",
    "menu_access on Alerts & Report", "menu_access on Action Log",
}


def keep(p):
    name = f"{p.permission.name} on {p.view_menu.name}"
    if name in KEEP_WRITE_STATE:
        return True
    if p.permission.name.startswith("can_write"):
        return False
    if p.permission.name in DROP_PERM_NAMES:
        return False
    if name in DROP_MENUS:
        return False
    return True


app = create_app()
with app.app_context():
    import superset
    sm = superset.security_manager
    alpha = sm.find_role("Alpha")
    kept = [p for p in alpha.permissions if keep(p)]
    dropped = [f"{p.permission.name} on {p.view_menu.name}"
               for p in alpha.permissions if not keep(p)]
    role = sm.find_role("AnalysteRO")
    if role is None:
        sm.add_role("AnalysteRO")
        role = sm.find_role("AnalysteRO")
        print("created role AnalysteRO id=", role.id)
    sm.set_role("AnalysteRO", lambda pv: True, kept)
    print(f"AnalysteRO perms: {len(kept)} kept, {len(dropped)} dropped")
    for d in sorted(dropped):
        print("  dropped:", d)
    user = sm.find_user("analyste")
    if user is not None:
        user.roles = [sm.find_role("AnalysteRO")]
        from superset.extensions import db
        db.session.commit()
        print("analyste roles ->", [r.name for r in user.roles])
    else:
        print("analyste user not found yet (create_users.py will create it with this role)")
