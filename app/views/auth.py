from __future__ import annotations

from flask import Blueprint, render_template, redirect, url_for, flash, request
from flask_login import login_user, logout_user, current_user, login_required

from .. import db
from ..models import User
from ..forms import LoginForm, UserCreateForm
from ..utils.time import now_naive_local

bp = Blueprint("auth", __name__)

def admin_required():
    if not current_user.is_authenticated or not getattr(current_user, "is_admin", False):
        flash("Admin access required", "warning")
        return redirect(url_for("main.dashboard"))
    return None

@bp.route("/login", methods=["GET", "POST"])
def login():
    if current_user.is_authenticated:
        return redirect(url_for("main.dashboard"))
    form = LoginForm()
    if form.validate_on_submit():
        user = User.query.filter_by(username=form.username.data.strip()).one_or_none()
        if not user or not user.check_password(form.password.data):
            flash("Invalid username or password", "danger")
        else:
            login_user(user, remember=form.remember.data)
            nxt = request.args.get("next") or url_for("main.dashboard")
            return redirect(nxt)
    return render_template("auth/login.html", form=form)

@bp.get("/logout")
@login_required
def logout():
    logout_user()
    flash("Logged out", "info")
    return redirect(url_for("auth.login"))

@bp.get("/users")
@login_required
def users():
    deny = admin_required()
    if deny:
        return deny
    users = User.query.order_by(User.created_at.desc()).all()
    return render_template("auth/users.html", users=users)

@bp.route("/users/new", methods=["GET", "POST"])
@login_required
def user_new():
    deny = admin_required()
    if deny:
        return deny
    form = UserCreateForm()
    if form.validate_on_submit():
        uname = form.username.data.strip()
        if User.query.filter_by(username=uname).first():
            flash("Username already exists", "warning")
        else:
            u = User(username=uname, is_admin=bool(form.is_admin.data))
            u.set_password(form.password.data)
            db.session.add(u); db.session.commit()
            flash("User created", "success")
            return redirect(url_for("auth.users"))
    return render_template("auth/user_new.html", form=form)
