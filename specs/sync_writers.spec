setup
{
  CREATE EXTENSION pg_change_tracking;
  CREATE TABLE public.iso_t (id integer PRIMARY KEY, v text);
  SELECT change_tracking.enable('public.iso_t');
}

teardown
{
  SELECT change_tracking.disable('public.iso_t');
  DROP TABLE public.iso_t;
  DROP EXTENSION pg_change_tracking;
}

session "s1"
step "s1_begin" { BEGIN; }
step "s1_write_a" { INSERT INTO public.iso_t VALUES (1, 'a'); }
step "s1_commit" { COMMIT; }

session "s2"
step "s2_begin" { BEGIN; }
step "s2_write_b" { INSERT INTO public.iso_t VALUES (2, 'b'); }
step "s2_commit" { COMMIT; }

session "reader"
step "r_begin" { BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY; }
step "r_current" { SELECT change_tracking.current_version(); }
step "r_changes_1" { SELECT id, change_version, change_operation FROM change_tracking.changes_1(1) ORDER BY id; }
step "r_min" { SELECT change_tracking.min_valid_version('public.iso_t'); }
step "r_commit" { COMMIT; }
step "r2_begin" { BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY; }
step "r2_current" { SELECT change_tracking.current_version(); }
step "r2_changes_2" { SELECT id, change_version, change_operation FROM change_tracking.changes_1(2) ORDER BY id; }
step "r2_commit" { COMMIT; }

permutation "s1_begin" "s2_begin" "s2_write_b" "s2_commit" "r_begin" "r_current" "r_changes_1" "r_min" "r_commit" "s1_write_a" "s1_commit" "r2_begin" "r2_current" "r2_changes_2" "r2_commit"
