MODULE_big = pg_change_tracking

PG_CPPFLAGS = --std=c99
OBJS = src/pg_change_tracking.o

EXTENSION = pg_change_tracking
DATA = pg_change_tracking--0.0.1.sql
PGFILEDESC = "pg_change_tracking - track changed primary keys"

REGRESS = install catalog read protect cleanup
REGRESS_OPTS = --max-connections=1 --outputdir=$(CURDIR)/log/regress

ISOLATION_TESTS = cleanup_reader

PG_CONFIG ?= pg_config
PGXS := $(shell $(PG_CONFIG) --pgxs)
include $(PGXS)

# Test output stays under log/ so clean removes only generated artifacts.
pg_regress_clean_files = regression.diffs regression.out tmp_check/ \
	tmp_check_iso/ log/

PG_BINDIR := $(shell $(PG_CONFIG) --bindir)
CONSUMER = pgct_consumer
CONSUMER_SRC = src/consumer.c
CONSUMER_CFLAGS = -std=c99 -Wall -Wextra -Werror -O2 \
	-D_POSIX_C_SOURCE=200809L -pthread -I$(shell $(PG_CONFIG) --includedir)

all: $(CONSUMER)

$(CONSUMER): $(CONSUMER_SRC)
	$(CC) $(CONSUMER_CFLAGS) $(PG_CFLAGS) $(CONSUMER_SRC) \
		$(PG_LDFLAGS) -L$(shell $(PG_CONFIG) --libdir) -lpq -lpthread -o $@

installcheck: prepare-test-output installcheck-isolation

prepare-test-output:
	$(MKDIR_P) $(CURDIR)/log/regress $(CURDIR)/log/iso

installcheck-isolation: submake prepare-test-output
	$(pg_isolation_regress_installcheck) --dbname=isolation_regression \
		--max-connections=1 --outputdir=$(CURDIR)/log/iso $(ISOLATION_TESTS)

install: install-consumer

install-consumer: $(CONSUMER)
	$(MKDIR_P) '$(DESTDIR)$(PG_BINDIR)'
	$(INSTALL_PROGRAM) $(CONSUMER) '$(DESTDIR)$(PG_BINDIR)/$(CONSUMER)'

uninstall: uninstall-consumer

uninstall-consumer:
	rm -f '$(DESTDIR)$(PG_BINDIR)/$(CONSUMER)'

clean: clean-consumer clean-generated

clean-consumer:
	rm -f $(CONSUMER)

clean-generated:
	rm -rf results/ output_iso/ 2>/dev/null || true

.PHONY: all check-format test-memory install-consumer uninstall-consumer \
	clean-consumer clean-generated prepare-test-output installcheck-isolation

check-format:
	clang-format --dry-run --Werror src/pg_change_tracking.c src/consumer.c

test-memory:
	./scripts/test_memory.sh
