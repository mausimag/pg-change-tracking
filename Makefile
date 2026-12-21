MODULE_big = pg_change_tracking

PG_CPPFLAGS = --std=c99
OBJS = pg_change_tracking.o

EXTENSION = pg_change_tracking
DATA = pg_change_tracking--0.0.1.sql
PGFILEDESC = "pg_change_tracking - track changed primary keys"

REGRESS = install catalog capture read protect cleanup
REGRESS_OPTS = --max-connections=1

ISOLATION = sync_writers sync_serialization sync_rollback sync_same_key cleanup_reader

PG_CONFIG ?= pg_config
PGXS := $(shell $(PG_CONFIG) --pgxs)
include $(PGXS)

.PHONY: check-format test-memory benchmark
check-format:
	clang-format --dry-run --Werror pg_change_tracking.c

test-memory:
	./scripts/test_memory.sh

benchmark:
	./scripts/benchmark.sh
