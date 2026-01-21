from __future__ import annotations

from flask import Blueprint, render_template, request, redirect, url_for, flash
from flask_login import login_required, current_user

from ..models import ActionHistory


bp = Blueprint("history", __name__)


def _admin_required():
    if not current_user.is_authenticated or not getattr(current_user, "is_admin", False):
        flash("Admin access required", "warning")
        return redirect(url_for("main.dashboard"))
    return None


@bp.get("/history")
@login_required
def index():
    """Show current user's history."""
    page = max(int(request.args.get("page", 1)), 1)
    per_page = min(max(int(request.args.get("per_page", 50)), 10), 200)

    q = ActionHistory.query.filter(ActionHistory.user_id == current_user.id)
    q = q.order_by(ActionHistory.created_at.desc())
    items = q.paginate(page=page, per_page=per_page, error_out=False)
    return render_template(
        "history/index.html",
        items=items,
        mode="mine",
    )


@bp.get("/history/all")
@login_required
def all_history():
    """Admin: show all users history with filters."""
    deny = _admin_required()
    if deny:
        return deny

    page = max(int(request.args.get("page", 1)), 1)
    per_page = min(max(int(request.args.get("per_page", 50)), 10), 200)
    username = (request.args.get("username") or "").strip()

    q = ActionHistory.query
    if username:
        q = q.filter(ActionHistory.username.ilike(f"%{username}%"))

    q = q.order_by(ActionHistory.created_at.desc())
    items = q.paginate(page=page, per_page=per_page, error_out=False)

    return render_template(
        "history/index.html",
        items=items,
        mode="all",
        username=username,
    )
