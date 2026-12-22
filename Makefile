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

.PHONY: check-format test-memory benchmark logical-consumer
check-format:
	clang-format --dry-run --Werror pg_change_tracking.c

test-memory:
	./scripts/test_memory.sh

benchmark:
	./scripts/benchmark.sh

logical-consumer: experimental/logical/pgct_logical_consumer

experimental/logical/pgct_logical_consumer: experimental/logical/pgct_logical_consumer.c
	$(CC) -std=c99 -Wall -Wextra -Werror -O2 -D_POSIX_C_SOURCE=200809L \
		-pthread -I$(shell $(PG_CONFIG) --includedir) \
		experimental/logical/pgct_logical_consumer.c \
		-L$(shell $(PG_CONFIG) --libdir) -lpq -lpthread -o $@
