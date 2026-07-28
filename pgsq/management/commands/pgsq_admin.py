"""``manage.py pgsq_admin`` — inspect and maintain the pgsq task queue.

Subcommands
------------
  pgsq_admin              Queue overview: counts by status, per-tenant
                          breakdown, stale-RUNNING detection.
  pgsq_admin inspect ID   Full details for a single task (status, timing,
                          errors, retry info).
  pgsq_admin reap         Reap RUNNING tasks older than --threshold minutes
                          (default 10).  Use --dry-run to preview.
  pgsq_admin reap --all   Emergency: reap ALL RUNNING tasks regardless of age.
  pgsq_admin enqueue TASK Enqueue a task for testing.  TASK is either a
                          built-in name (add, hello, fail) or a dotted
                          path (myapp.tasks.my_func).  Args are JSON via
                          --args/--kwargs.

Common flags
------------
  --tenant EMAIL    Filter the overview / set tenant for enqueue.
  --threshold MIN   Stale threshold in minutes (default: 10).
  --dry-run         Preview only — don't modify any rows (reap only).

Monitor mode
------------
  pgsq_admin monitor        Check queue health; exit 1 if problems found.
  pgsq_admin monitor --email-alert kamal@kafkai.com
                             Also send an email alert when problems found.
  pgsq_admin monitor --quiet  Only output when problems found (for cron).
  pgsq_admin monitor --stale-min 10  Stale-RUNNING threshold (default: 10).
  pgsq_admin monitor --pending-min 5  Pending-waiting threshold (default: 5).
"""

import json
from datetime import timedelta

from django.core.management.base import BaseCommand, CommandError
from django.db import connection
from django.utils import timezone
from django.utils.module_loading import import_string

from pgsq.models import PgsqTask, PgsqTaskSlot

DEFAULT_STALE_THRESHOLD_MIN = 10


class Command(BaseCommand):
    help = "Inspect and maintain the pgsq task queue."

    # ------------------------------------------------------------------
    #  Argument parsing
    # ------------------------------------------------------------------

    def add_arguments(self, parser):
        parser.add_argument(
            "action",
            nargs="?",
            default="status",
            choices=["status", "inspect", "reap", "enqueue", "monitor"],
            help="Action: status (default), inspect <task_id>, reap, enqueue <task>, monitor",
        )
        parser.add_argument(
            "task_id",
            nargs="?",
            help="Task ID to inspect (for 'inspect') or task name/path (for 'enqueue')",
        )
        parser.add_argument(
            "--tenant",
            metavar="EMAIL",
            help="Filter overview to a single tenant_id, or set tenant for enqueue",
        )
        parser.add_argument(
            "--threshold",
            type=int,
            default=DEFAULT_STALE_THRESHOLD_MIN,
            metavar="MIN",
            help=f"Stale threshold in minutes (default: {DEFAULT_STALE_THRESHOLD_MIN})",
        )
        parser.add_argument(
            "--all",
            action="store_true",
            dest="reap_all",
            help="Reap ALL running tasks regardless of age (emergency cleanup).",
        )
        parser.add_argument(
            "--dry-run",
            action="store_true",
            help="Preview only — don't modify any rows.",
        )
        parser.add_argument(
            "--email-alert",
            metavar="EMAIL",
            dest="email_alert",
            help="Send an email alert to this address when problems found (monitor only).",
        )
        parser.add_argument(
            "--quiet",
            action="store_true",
            help="Suppress output when no problems found (monitor only).",
        )
        parser.add_argument(
            "--stale-min",
            type=int,
            default=DEFAULT_STALE_THRESHOLD_MIN,
            metavar="MIN",
            dest="stale_min",
            help=f"Stale-RUNNING threshold in minutes (monitor only, default: {DEFAULT_STALE_THRESHOLD_MIN}).",
        )
        parser.add_argument(
            "--pending-min",
            type=int,
            default=5,
            metavar="MIN",
            dest="pending_min",
            help="Pending-waiting threshold in minutes (monitor only, default: 5).",
        )
        parser.add_argument(
            "--args",
            default="[]",
            dest="enqueue_args",
            metavar="JSON",
            help="Positional args for enqueue, as a JSON array (default: [])",
        )
        parser.add_argument(
            "--kwargs",
            default="{}",
            dest="enqueue_kwargs",
            metavar="JSON",
            help="Keyword args for enqueue, as a JSON object (default: {})",
        )

    # ------------------------------------------------------------------
    #  Dispatch
    # ------------------------------------------------------------------

    def handle(self, *args, **options):
        action = options["action"]

        if action == "inspect":
            if not options["task_id"]:
                raise CommandError("inspect requires a task_id argument")
            self._inspect(options["task_id"])
        elif action == "reap":
            self._reap(
                threshold_min=options["threshold"],
                reap_all=options["reap_all"],
                dry_run=options["dry_run"],
            )
        elif action == "enqueue":
            if not options["task_id"]:
                raise CommandError("enqueue requires a task name or dotted path")
            self._enqueue(
                task_spec=options["task_id"],
                tenant=options["tenant"],
                args_json=options["enqueue_args"],
                kwargs_json=options["enqueue_kwargs"],
            )
        elif action == "monitor":
            self._monitor(
                stale_min=options["stale_min"],
                pending_min=options["pending_min"],
                email_alert=options["email_alert"],
                quiet=options["quiet"],
            )
        else:
            self._status(
                tenant=options["tenant"],
                threshold_min=options["threshold"],
            )

    # ------------------------------------------------------------------
    #  status — queue overview
    # ------------------------------------------------------------------

    def _status(self, *, tenant, threshold_min):
        threshold = timedelta(minutes=threshold_min)
        now = timezone.now()

        qs = PgsqTask.objects.all()
        if tenant:
            qs = qs.filter(tenant_id=tenant)

        # --- Summary by status ---
        self.stdout.write("")
        self.stdout.write("pgsq Queue Overview")
        self.stdout.write("====================")
        self.stdout.write("")

        status_counts = {}
        for status, label in PgsqTask._meta.get_field("status").choices:
            count = qs.filter(status=status).count()
            status_counts[status] = count
            self.stdout.write(f"  {label:<12} {count}")

        total = sum(status_counts.values())
        self.stdout.write(f"  {'Total':<12} {total}")
        self.stdout.write("")

        # --- Stale RUNNING detection ---
        running_qs = qs.filter(status="RUNNING")
        stale_qs = running_qs.filter(
            started_at__lt=now - threshold
        )

        stale_count = stale_qs.count()
        if stale_count:
            self.stdout.write(
                self.style.WARNING(
                    f"  ⚠ {stale_count} stale RUNNING task(s) "
                    f"(older than {threshold_min} min) — run "
                    f"'pgsq_admin reap' to clear them"
                )
            )
            self.stdout.write("")
            self._print_task_table(stale_qs, title="Stale RUNNING tasks")
            self.stdout.write("")
        elif running_qs.exists():
            self.stdout.write(
                f"  {running_qs.count()} RUNNING task(s), all within {threshold_min} min — OK"
            )
            self.stdout.write("")
        else:
            self.stdout.write("  No RUNNING tasks.")
            self.stdout.write("")

        # --- Delayed tasks (READY/FAILED, retry_time passed, still waiting) ---
        now = timezone.now()
        delayed_qs = qs.filter(
            status__in=["READY", "FAILED"],
            retry_time__lte=now,
        ).order_by("created_at")

        delayed_count = delayed_qs.count()
        if delayed_count:
            oldest = delayed_qs.first()
            oldest_age = self._age(oldest.created_at)
            self.stdout.write(
                self.style.WARNING(
                    f"  ⚠ {delayed_count} task(s) waiting in queue"
                    f" (oldest waiting {oldest_age})"
                )
            )
            self.stdout.write("")
            self._print_task_table(delayed_qs, title="Waiting tasks")
            self.stdout.write("")
        else:
            self.stdout.write("  No delayed tasks in queue.")
            self.stdout.write("")

        # --- Per-tenant breakdown ---
        self.stdout.write("Per-tenant breakdown")
        self.stdout.write("--------------------")
        self.stdout.write("")

        tenant_qs = qs.values("tenant_id").annotate(
            ready=self._count_for("READY"),
            running=self._count_for("RUNNING"),
            failed=self._count_for("FAILED"),
            successful=self._count_for("SUCCESSFUL"),
        ).order_by("-running", "-ready")

        header = (
            f"  {'Tenant':<35} {'READY':>6} {'RUNNING':>8} "
            f"{'FAILED':>7} {'DONE':>6} {'Slots':>5}"
        )
        self.stdout.write(header)
        self.stdout.write(f"  {'-' * (35 + 6 + 8 + 7 + 6 + 5 + 5)}")

        for row in tenant_qs:
            slot = self._get_slot(row["tenant_id"])
            self.stdout.write(
                f"  {row['tenant_id'][:35]:<35} {row['ready']:>6} "
                f"{row['running']:>8} {row['failed']:>7} "
                f"{row['successful']:>6} {slot:>5}"
            )
        self.stdout.write("")

    # ------------------------------------------------------------------
    #  inspect — single task details
    # ------------------------------------------------------------------

    def _inspect(self, task_id):
        try:
            row = PgsqTask.objects.get(task_id=task_id)
        except PgsqTask.DoesNotExist:
            raise CommandError(f"Task {task_id!r} does not exist")

        self.stdout.write("")
        self.stdout.write(f"Task {row.task_id}")
        self.stdout.write(f"{'-' * (5 + len(row.task_id))}")
        self.stdout.write("")

        self.stdout.write(f"  Status:            {row.status}")
        self.stdout.write(f"  Function:          {row.func_path}")
        self.stdout.write(f"  Name:              {row.name or '(none)'}")
        self.stdout.write(f"  Tenant:            {row.tenant_id}")
        self.stdout.write(f"  Priority:          {row.priority}")
        self.stdout.write(f"  Queue:             {row.queue_name}")
        self.stdout.write(f"  Backend:           {row.backend_alias}")
        self.stdout.write(f"  Takes context:     {row.takes_context}")
        self.stdout.write("")

        self.stdout.write(f"  Created:           {row.created_at}")
        if row.enqueued_at:
            self.stdout.write(
                f"  Enqueued:          {row.enqueued_at}"
                f" (waited {self._delta(row.created_at, row.enqueued_at)})"
            )
        if row.started_at:
            if row.finished_at:
                self.stdout.write(
                    f"  Started:           {row.started_at}"
                    f" (queued {self._delta(row.enqueued_at or row.created_at, row.started_at)})"
                )
            else:
                self.stdout.write(
                    f"  Started:           {row.started_at}"
                    f" (queued {self._delta(row.enqueued_at or row.created_at, row.started_at)},"
                    f" still running {self._age(row.started_at)})"
                )
        if row.finished_at:
            self.stdout.write(
                f"  Finished:          {row.finished_at}"
                f" (ran {self._delta(row.started_at, row.finished_at)})"
            )
        if row.last_attempted_at:
            self.stdout.write(
                f"  Last attempted:    {row.last_attempted_at}"
                f" ({self._delta(row.finished_at or row.last_attempted_at, None)})"
            )
        if row.retry_time:
            now = timezone.now()
            eta = row.retry_time - now
            if eta.total_seconds() > 0:
                self.stdout.write(
                    f"  Retry after:       {row.retry_time}"
                    f" (in {self._fmt_duration(int(eta.total_seconds()))})"
                )
            else:
                self.stdout.write(
                    f"  Retry after:       {row.retry_time}"
                    f" (overdue by {self._fmt_duration(int(-eta.total_seconds()))})"
                )
        self.stdout.write("")

        if row.args:
            self.stdout.write(f"  Args:              {row.args}")
        if row.kwargs:
            self.stdout.write(f"  Kwargs:            {row.kwargs}")
        if row.return_value is not None:
            self.stdout.write(f"  Return value:      {row.return_value}")
        self.stdout.write("")

        if row.errors:
            self.stdout.write("  Errors:")
            for i, err in enumerate(row.errors, 1):
                exc_path = err.get("exception_class_path", "?")
                self.stdout.write(f"    [{i}] {exc_path}")
                traceback = err.get("traceback", "")
                if traceback:
                    for line in traceback.strip().splitlines():
                        self.stdout.write(f"        {line}")
        else:
            self.stdout.write("  Errors:            (none)")

        self.stdout.write("")

    # ------------------------------------------------------------------
    #  reap — clear stale RUNNING tasks
    # ------------------------------------------------------------------

    def _reap(self, *, threshold_min, reap_all, dry_run):
        threshold = timedelta(minutes=threshold_min)
        now = timezone.now()

        qs = PgsqTask.objects.filter(status="RUNNING")
        if reap_all:
            label = "ALL RUNNING tasks (regardless of age)"
        else:
            qs = qs.filter(started_at__lt=now - threshold)
            label = f"stale RUNNING tasks (older than {threshold_min} min)"

        count = qs.count()

        if count == 0:
            self.stdout.write(
                f"No {label} to reap."
            )
            return

        if dry_run:
            self.stdout.write(
                self.style.WARNING(
                    f"DRY RUN — would reap {count} {label}:"
                )
            )
            self._print_task_table(qs, title="Tasks that would be reaped")
            return

        # Show what we're about to reap
        self.stdout.write(
            self.style.WARNING(
                f"Reaping {count} {label} …"
            )
        )
        self._print_task_table(qs, title="Reaping")

        # Bulk update: mark FAILED with near-future retry_time
        stale_error = [{
            "exception_class_path": "pgsq.admin.Reaped",
            "traceback": (
                "Task reaped by pgsq_admin reap"
                + (" (--all)" if reap_all else "")
                + " — was RUNNING beyond stale threshold, "
                "worker thread likely crashed or lost its DB connection."
            ),
        }]

        updated = qs.update(
            status="FAILED",
            finished_at=now,
            last_attempted_at=now,
            retry_time=now + timedelta(seconds=5),
            errors=stale_error,
        )
        self.stdout.write(
            self.style.SUCCESS(f"  Reaped {updated} task(s).")
        )
        self.stdout.write(
            "  They will be retried automatically (retry_time = now + 5s)."
        )

    # ------------------------------------------------------------------
    #  enqueue — enqueue a task for testing
    # ------------------------------------------------------------------

    # Built-in test tasks: short name → dotted path
    BUILTIN_TASKS = {
        "add": "pgsq.test_tasks.add",
        "hello": "pgsq.sample_tasks.hello",
        "fail": "pgsq.test_tasks.fail_always",
    }

    def _enqueue(self, *, task_spec, tenant, args_json, kwargs_json):
        # Resolve the task callable
        dotted = self.BUILTIN_TASKS.get(task_spec, task_spec)
        try:
            func = import_string(dotted)
        except ImportError as e:
            raise CommandError(f"Cannot import {dotted!r}: {e}")

        # func should be a Task instance (decorated by @task())
        from django_tasks.base import Task as TaskClass

        if not isinstance(func, TaskClass):
            raise CommandError(
                f"{dotted!r} is not a @task()-decorated function "
                f"(got {type(func).__name__})"
            )

        # Parse args/kwargs as JSON
        try:
            args = json.loads(args_json)
            if not isinstance(args, list):
                raise ValueError("must be a JSON array")
        except (json.JSONDecodeError, ValueError) as e:
            raise CommandError(f"Invalid --args JSON: {e}")

        try:
            kwargs = json.loads(kwargs_json)
            if not isinstance(kwargs, dict):
                raise ValueError("must be a JSON object")
        except (json.JSONDecodeError, ValueError) as e:
            raise CommandError(f"Invalid --kwargs JSON: {e}")

        # Enqueue
        if tenant:
            result = func.using(tenant_id=tenant).enqueue(*args, **kwargs)
        else:
            result = func.enqueue(*args, **kwargs)

        self.stdout.write(
            self.style.SUCCESS(f"Enqueued task {dotted}")
        )
        self.stdout.write(f"  Task ID:  {result.id}")
        self.stdout.write(f"  Status:   {result.status}")
        self.stdout.write(f"  Args:     {args}")
        if kwargs:
            self.stdout.write(f"  Kwargs:   {kwargs}")
        if tenant:
            self.stdout.write(f"  Tenant:   {tenant}")
        self.stdout.write(
            f"\n  Inspect with:  manage.py pgsq_admin inspect {result.id}"
        )

    # ------------------------------------------------------------------
    #  monitor — queue health check (for cron / alerting)
    # ------------------------------------------------------------------

    def _monitor(self, *, stale_min, pending_min, email_alert, quiet):
        """Check queue health. Exit 1 if problems found.

        Two conditions trigger an alert:
          1. Stale RUNNING tasks (older than --stale-min minutes) —
             worker threads that crashed or lost their DB connection,
             holding tenant fair-queue slots hostage.
          2. Pending tasks waiting longer than --pending-min minutes —
             READY/FAILED with retry_time passed but not claimed, which
             means the worker is down or can't keep up.
        """
        now = timezone.now()
        stale_threshold = timedelta(minutes=stale_min)
        pending_threshold = timedelta(minutes=pending_min)
        problems = []

        # --- Stale RUNNING ---
        stale_qs = PgsqTask.objects.filter(
            status="RUNNING",
            started_at__lt=now - stale_threshold,
        )
        stale_count = stale_qs.count()
        if stale_count:
            problems.append(
                f"STALE RUNNING: {stale_count} task(s) have been RUNNING "
                f"longer than {stale_min} minutes — worker threads likely "
                f"crashed or lost DB connection. Run 'pgsq_admin reap' to clear."
            )
            stale_rows = list(stale_qs.order_by("started_at")[:20])
            for r in stale_rows:
                problems.append(
                    f"  {r.task_id}  tenant={r.tenant_id}  "
                    f"started={r.started_at}  age={self._age(r.started_at)}"
                )

        # --- Pending tasks waiting too long ---
        pending_qs = PgsqTask.objects.filter(
            status__in=["READY", "FAILED"],
            retry_time__lte=now,
            created_at__lt=now - pending_threshold,
        ).order_by("created_at")
        pending_count = pending_qs.count()
        if pending_count:
            oldest = pending_qs.first()
            problems.append(
                f"PENDING BACKLOG: {pending_count} task(s) waiting in queue "
                f"longer than {pending_min} minutes (oldest waiting "
                f"{self._age(oldest.created_at)}) — worker may be down or "
                f"overloaded."
            )
            for r in pending_qs[:20]:
                problems.append(
                    f"  {r.task_id}  tenant={r.tenant_id}  "
                    f"status={r.status}  age={self._age(r.created_at)}"
                )

        # --- Output ---
        if not problems:
            if not quiet:
                self.stdout.write(
                    self.style.SUCCESS(
                        f"pgsq queue OK — 0 stale RUNNING, 0 pending backlog "
                        f"(thresholds: {stale_min}m stale, {pending_min}m pending)"
                    )
                )
            return

        report = "\n".join(problems)
        self.stdout.write(
            self.style.ERROR(f"pgsq queue ALERT\n{'=' * 40}\n{report}")
        )

        # --- Email alert ---
        if email_alert:
            try:
                from django.conf import settings
                from akita.deliveries.email import send_email_via_django

                subject = f"[pgsq ALERT] {stale_count} stale, {pending_count} pending"
                body = (
                    f"pgsq queue health check found problems:\n\n"
                    f"{report}\n\n"
                    f"Run on the server:\n"
                    f"  python manage.py pgsq_admin        # full overview\n"
                    f"  python manage.py pgsq_admin reap    # clear stale RUNNING\n"
                )
                send_email_via_django(
                    subject,
                    body,
                    settings.AXT_SUPPORT_EMAIL,
                    [email_alert],
                )
                self.stdout.write(
                    self.style.SUCCESS(f"Alert email sent to {email_alert}")
                )
            except Exception as exc:
                self.stdout.write(
                    self.style.ERROR(f"Failed to send email alert: {exc}")
                )

        # Exit non-zero so cron / monitoring knows there's a problem
        raise SystemExit(1)

    # ------------------------------------------------------------------
    #  Helpers
    # ------------------------------------------------------------------

    @staticmethod
    def _count_for(status):
        """Return a Sum(Case/When) expression counting rows matching *status*."""
        from django.db.models import Case, IntegerField, Sum, When

        return Sum(
            Case(
                When(status=status, then=1),
                default=0,
                output_field=IntegerField(),
            )
        )

    @staticmethod
    def _get_slot(tenant_id):
        """Return the slot limit for *tenant_id* (default 3 if no row)."""
        try:
            slot = PgsqTaskSlot.objects.get(tenant_id=tenant_id)
            return slot.slots
        except PgsqTaskSlot.DoesNotExist:
            return 3  # DEFAULT_SLOTS

    @staticmethod
    def _fmt_duration(total_secs):
        """Format seconds as a compact human-readable duration."""
        if total_secs < 0:
            return f"-\u2212{-total_secs}s"
        if total_secs < 60:
            return f"{total_secs}s"
        mins, secs = divmod(total_secs, 60)
        if mins < 60:
            return f"{mins}m {secs}s"
        hours, mins = divmod(mins, 60)
        if hours < 24:
            return f"{hours}h {mins}m"
        days, hours = divmod(hours, 24)
        return f"{days}d {hours}h"

    @classmethod
    def _age(cls, ts):
        """Human-readable elapsed time since *ts* (e.g. '3m 12s', '2h 5m')."""
        if ts is None:
            return "\u2014"
        return cls._fmt_duration(int((timezone.now() - ts).total_seconds()))

    @classmethod
    def _delta(cls, start, end):
        """Human-readable duration between two timestamps, or age from now."""
        if start is None:
            return "\u2014"
        if end is not None:
            return cls._fmt_duration(int((end - start).total_seconds()))
        # No end yet — show how long ago the start was
        return f"{cls._age(start)} ago"

    def _print_task_table(self, qs, *, title):
        """Print a compact table of task rows from *qs*."""
        self.stdout.write(f"  {title}:")
        self.stdout.write(
            f"  {'Task ID':<36} {'Status':<10} {'Age':<12} {'Tenant':<25}"
        )
        self.stdout.write(f"  {'-' * 85}")

        for row in qs.order_by("started_at", "created_at")[:50]:
            age = self._age(row.started_at or row.created_at)
            self.stdout.write(
                f"  {row.task_id:<36} {row.status:<10} "
                f"{age:<12} {row.tenant_id[:25]:<25}"
            )

        total = qs.count()
        if total > 50:
            self.stdout.write(f"  ... and {total - 50} more")