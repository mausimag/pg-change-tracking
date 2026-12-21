setup
{
  CREATE EXTENSION pg_change_tracking;
  CREATE TABLE public.iso_cleanup (id integer PRIMARY KEY, v text);
  SELECT change_tracking.enable('public.iso_cleanup');
  SELECT change_tracking.configure(change_retention => interval '1 hour');
}

teardown
{
  SELECT change_tracking.disable('public.iso_cleanup');
  DROP TABLE public.iso_cleanup;
  DROP EXTENSION pg_change_tracking;
}

session "reader"
step "r_begin" { BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY; }
step "r_before_min" { SELECT change_tracking.min_valid_version('public.iso_cleanup'); }
step "r_before_changes" { SELECT id, change_version, change_operation FROM change_tracking.changes_1(1); }
step "r_before_current" { SELECT change_tracking.current_version(); }
step "r_after_min" { SELECT change_tracking.min_valid_version('public.iso_cleanup'); }
step "r_after_changes" { SELECT id, change_version, change_operation FROM change_tracking.changes_1(1); }
step "r_after_current" { SELECT change_tracking.current_version(); }
step "r_commit" { COMMIT; }
step "r2_begin" { BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY; }
step "r2_min" { SELECT change_tracking.min_valid_version('public.iso_cleanup'); }
step "r2_changes_3" { SELECT id, change_version, change_operation FROM change_tracking.changes_1(3); }
step "r2_current" { SELECT change_tracking.current_version(); }
step "r2_expired" { SELECT * FROM change_tracking.changes_1(2); }
step "r2_rollback" { ROLLBACK; }

session "cleaner"
step "c_seed_insert" { INSERT INTO public.iso_cleanup VALUES (1, 'a'); }
step "c_seed_update1" { UPDATE public.iso_cleanup SET v = 'b' WHERE id = 1; }
step "c_seed_update2" { UPDATE public.iso_cleanup SET v = 'c' WHERE id = 1; }
step "c_seed_age" { UPDATE _change_tracking.versions SET committed_at = now() - interval '2 hours' WHERE version IN (1, 2, 3); }
step "c_cleanup" { SELECT change_tracking.cleanup(); }
step "c_state" { SELECT cleaned_through FROM _change_tracking.state; }
step "c_versions" { SELECT count(*) FROM _change_tracking.versions; }

permutation "c_seed_insert" "c_seed_update1" "c_seed_update2" "c_seed_age" "r_begin" "r_before_min" "r_before_changes" "r_before_current" "c_cleanup" "c_state" "c_versions" "r_after_min" "r_after_changes" "r_after_current" "r_commit" "r2_begin" "r2_min" "r2_changes_3" "r2_current" "r2_expired" "r2_rollback"
