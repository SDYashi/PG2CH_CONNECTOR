from flask_wtf import FlaskForm
from wtforms import StringField, IntegerField, PasswordField, BooleanField, TextAreaField, SelectField
from wtforms.validators import DataRequired, Optional, Length, NumberRange

class ConnectionForm(FlaskForm):
    name = StringField("Name", validators=[DataRequired(), Length(max=120)])

    pg_host = StringField("PG Host", validators=[DataRequired()])
    pg_port = IntegerField("PG Port", validators=[DataRequired(), NumberRange(min=1, max=65535)])
    pg_user = StringField("PG User", validators=[DataRequired()])
    pg_password = PasswordField("PG Password", validators=[DataRequired()])
    pg_db = StringField("PG Database", validators=[DataRequired()])
    pg_schemas = StringField("PG Schemas (comma separated)", validators=[DataRequired()])
    pg_tables = TextAreaField("PG Tables (optional, one per line schema.table)", validators=[Optional()])

    ch_host = StringField("CH Host", validators=[DataRequired()])
    ch_port = IntegerField("CH Port", validators=[DataRequired(), NumberRange(min=1, max=65535)])
    ch_user = StringField("CH User", validators=[DataRequired()])
    ch_password = PasswordField("CH Password", validators=[Optional()])

    ch_db_mode = SelectField("CH DB Mode", choices=[("single","single"),("per_schema","per_schema"),("per_table","per_table")], validators=[DataRequired()])
    ch_database_name = StringField("CH Database Name (single)", validators=[DataRequired()])
    ch_db_prefix = StringField("CH DB Prefix (per_schema)", validators=[DataRequired()])
    ch_db_table_prefix = StringField("CH DB Table Prefix (per_table)", validators=[DataRequired()])

    batch_size = IntegerField("Batch Size", validators=[DataRequired(), NumberRange(min=1000, max=10_000_000)])
    parallel_jobs = IntegerField("Parallel Jobs", validators=[DataRequired(), NumberRange(min=1, max=64)])
    retry_count = IntegerField("Retry Count", validators=[DataRequired(), NumberRange(min=0, max=20)])
    retry_sleep = IntegerField("Retry Sleep (sec)", validators=[DataRequired(), NumberRange(min=0, max=600)])
    ch_engine = StringField("CH Engine", validators=[DataRequired()])
    ch_order_by = StringField("CH ORDER BY", validators=[DataRequired()])

    initial_delete = BooleanField("Initial Delete (truncate CH table on first run)")
    delete_wait = BooleanField("Delete Wait (sleep after delete)")
    dry_run = BooleanField("Dry Run (no writes)")

    apply_ud_log = BooleanField("Apply Update/Delete Log (pcch_synching_updatestatus)")
    ud_log_table = StringField("UD Log Table", validators=[DataRequired()])

class ScheduleForm(FlaskForm):
    name = StringField("Name", validators=[DataRequired(), Length(max=120)])
    enabled = BooleanField("Enabled")
    minute = StringField("Minute", validators=[DataRequired()])
    hour = StringField("Hour", validators=[DataRequired()])
    day_of_month = StringField("Day of month", validators=[DataRequired()])
    month = StringField("Month", validators=[DataRequired()])
    day_of_week = StringField("Day of week", validators=[DataRequired()])
    run_enabled_tables_only = BooleanField("Run enabled tables only")
    parallel_jobs = IntegerField("Parallel override", validators=[Optional(), NumberRange(min=1, max=64)])


class TableScheduleForm(FlaskForm):
    table_config_id = SelectField("Table", coerce=int, validators=[DataRequired()])
    cron_expr = StringField("Cron (min hour dom mon dow)", validators=[DataRequired(), Length(max=64)])
    mode = SelectField("Mode", choices=[("incremental","incremental"),("initial","initial"),("cdc","cdc")], validators=[DataRequired()])
    enabled = BooleanField("Enabled")


class LoginForm(FlaskForm):
    username = StringField("Username", validators=[DataRequired(), Length(max=120)])
    password = PasswordField("Password", validators=[DataRequired(), Length(min=3, max=255)])
    remember = BooleanField("Remember me")

class UserCreateForm(FlaskForm):
    username = StringField("Username", validators=[DataRequired(), Length(max=120)])
    password = PasswordField("Password", validators=[DataRequired(), Length(min=6, max=255)])
    is_admin = BooleanField("Admin user?", default=False)

class ClickHouseQueryForm(FlaskForm):
    connection_id = IntegerField("Connection ID", validators=[DataRequired()])
    query = TextAreaField("Query", validators=[DataRequired(), Length(min=1, max=20000)])
    limit = IntegerField("Limit (optional)", validators=[Optional(), NumberRange(min=1, max=500000)])
