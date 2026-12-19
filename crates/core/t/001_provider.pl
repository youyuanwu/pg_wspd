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
$node->stop('immediate');
$node->start;
is(sql('TABLE committed'), '42', 'native WAL replays a committed insert');
sql('INSERT INTO committed VALUES (43)');
is(sql('SELECT writes > 0 AND flushes > 0 FROM pg_wspd_wal_stats()'),
	't', 'provider remains active after crash recovery');
$node->stop;

done_testing();
