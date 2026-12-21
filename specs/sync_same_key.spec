setup
{
  CREATE EXTENSION pg_change_tracking;
  CREATE TABLE public.iso_t (id integer PRIMARY KEY, v text);
  SELECT change_tracking.enable('public.iso_t');
  INSERT INTO public.iso_t VALUES (1, 'init');
}

teardown
{
  SELECT change_tracking.disable('public.iso_t');
  DROP TABLE public.iso_t;
  DROP EXTENSION pg_change_tracking;
}

session "s1"
step "s1_begin" { BEGIN; }
step "s1_update_a" { UPDATE public.iso_t SET v = 'a' WHERE id = 1; }
step "s1_commit" { COMMIT; }

session "s2"
step "s2_begin" { BEGIN; }
step "s2_update_b" { UPDATE public.iso_t SET v = 'b' WHERE id = 1; }
step "s2_commit" { COMMIT; }

session "reader"
step "r_begin" { BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY; }
step "r_current" { SELECT change_tracking.current_version(); }
step "r_changes_2" { SELECT id, change_version, change_operation FROM change_tracking.changes_1(2) ORDER BY id; }
step "r_commit" { COMMIT; }
step "r2_begin" { BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY; }
step "r2_current" { SELECT change_tracking.current_version(); }
step "r2_changes_2" { SELECT id, change_version, change_operation FROM change_tracking.changes_1(2) ORDER BY id; }
step "r2_commit" { COMMIT; }
step "r3_begin" { BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY; }
step "r3_current" { SELECT change_tracking.current_version(); }
step "r3_changes_3" { SELECT id, change_version, change_operation FROM change_tracking.changes_1(3) ORDER BY id; }
step "r3_commit" { COMMIT; }

permutation "s1_begin" "s1_update_a" "s2_begin" "s2_update_b" "r_begin" "r_current" "r_changes_2" "r_commit" "s1_commit" "r2_begin" "r2_current" "r2_changes_2" "r2_commit" "s2_commit" "r3_begin" "r3_current" "r3_changes_3" "r3_commit"
