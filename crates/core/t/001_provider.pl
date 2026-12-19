use strict;
use warnings FATAL => 'all';

use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

my $node = PostgreSQL::Test::Cluster->new('wspd');
$node->init(extra => ['--wal-segsize=1']);
$node->start;
my ($status, $output, $error) = $node->psql('postgres', "LOAD 'pg_wspd'");
isnt($status, 0, 'registration outside shared preload fails');
like($error, qr/pg_wspd must be loaded via shared_preload_libraries/,
	'late load explains how to enable the provider');
$node->stop;

$node->append_conf('postgresql.conf', q{
shared_preload_libraries = 'pg_wspd'
fsync = on
autovacuum = off
});
$node->start;

sub sql
{
	return $node->safe_psql('postgres', shift);
}

sql(q{
CREATE EXTENSION pg_wspd;
CREATE TABLE committed (id int);
CHECKPOINT;
SELECT pg_switch_wal();
});
my ($probe_status, undef, $probe_error) =
  $node->psql('postgres', 'SELECT * FROM pg_wspd_ipc_status()');
isnt($probe_status, 0, 'IPC probe requires explicit configuration');
like($probe_error, qr/pg_wspd IPC probe is disabled/, 'disabled probe reports no service progress');
is(sql(q{
SELECT checkpoint_pages > 0 AND pages >= checkpoint_pages
   AND record_end::pg_lsn = insert_lsn::pg_lsn
   AND aborted_record IS NULL AND missing_continuation IS NULL
FROM pg_wspd_recovery_stats()
}), 't', 'clean startup reads the checkpoint before SQL extension creation');

# Each query uses a fresh backend. Two tiny forced writes share one WAL page.
my ($start, $writes, $logical, $physical, $flushes, $segments) = split /\|/,
  sql('SELECT pg_current_wal_lsn(), * FROM pg_wspd_wal_stats()');
sql("SELECT pg_logical_emit_message(false, 'wspd', 'a', true)");
sql("SELECT pg_logical_emit_message(false, 'wspd', 'b', true)");
is(sql(qq{
SELECT writes >= $writes + 2 AND flushes >= $flushes + 2
   AND logical_bytes - $logical = pg_wal_lsn_diff(pg_current_wal_lsn(), '$start')
   AND physical_bytes - $physical > logical_bytes - $logical
FROM pg_wspd_wal_stats()
}), 't', 'shared counters distinguish new WAL from whole-page rewrites');

sql('SELECT pg_switch_wal()');
is(sql("SELECT segment_flushes FROM pg_wspd_wal_stats()"), $segments + 1,
	'segment completion reaches the Rust flush callback');

sql('INSERT INTO committed VALUES (42)');
my $committed_end = sql('SELECT pg_current_wal_flush_lsn()');
$node->stop('immediate');
$node->start;
is(sql('TABLE committed'), '42', 'native WAL replays a committed insert');
is(sql(qq{
SELECT pages > checkpoint_pages AND checkpoint_pages > 0
   AND record_end::pg_lsn >= '$committed_end'::pg_lsn
   AND insert_lsn::pg_lsn = record_end::pg_lsn
   AND aborted_record IS NULL AND missing_continuation IS NULL
FROM pg_wspd_recovery_stats()
}), 't', 'startup reports recovery through the acknowledged commit across segment switches');
sql('INSERT INTO committed VALUES (43)');
is(sql('SELECT writes > 0 AND flushes > 0 FROM pg_wspd_wal_stats()'),
	't', 'provider remains active after crash recovery');

# As in PG19's 026_overwrite_contrecord.pl, make a disposable incomplete
# record by withholding the segment containing its continuation.
sql('CHECKPOINT; SELECT pg_switch_wal()');
my $previous = sql("SELECT pg_logical_emit_message(false, 'wspd', 'prefix', true)");
my $first = sql("SELECT pg_walfile_name('$previous'::pg_lsn)");
my $last = sql(q{
SELECT pg_walfile_name(pg_logical_emit_message(false, 'wspd',
    repeat('x', 1100000), true))
});
isnt($first, $last, 'test message spans a segment boundary');
$node->stop('immediate');
rename($node->data_dir . "/pg_wal/$last", $node->basedir . '/withheld')
  or die "cannot withhold continuation segment: $!";
$node->start;
is(sql(qq{
SELECT record_end::pg_lsn = '$previous'::pg_lsn
   AND aborted_record::pg_lsn = record_end::pg_lsn
   AND missing_continuation::pg_lsn = insert_lsn::pg_lsn
   AND insert_lsn::pg_lsn > record_end::pg_lsn
FROM pg_wspd_recovery_stats()
}), 't', 'incomplete continuation distinguishes record end from the next insertion point');
is(sql('SELECT count(*) FROM committed'), '2', 'earlier transactions survive');
$node->restart;
is(sql(q{
SELECT checkpoint_pages > 0 AND aborted_record IS NULL
   AND missing_continuation IS NULL AND record_end = insert_lsn
FROM pg_wspd_recovery_stats()
}), 't', 'clean restart does not retain stale continuation state');
$node->stop;

done_testing();
