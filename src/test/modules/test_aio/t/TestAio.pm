# Copyright (c) 2024-2026, PostgreSQL Global Development Group

=pod

=head1 NAME

TestAio - helpers for writing AIO related tests

=cut

package TestAio;

use strict;
use warnings FATAL => 'all';

use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;


=pod

=head1 METHODS

=over

=item TestAio::supported_io_methods()

Return an array of all the supported values for the io_method GUC

=cut

sub supported_io_methods()
{
	# The threaded server runs io_method=worker and io_method=io_uring as the
	# in-fiber "xtc" method, so testing them would test "xtc" twice.
	my @io_methods = ('xtc');

	# Return sync last, as it will least commonly fail
	push(@io_methods, "sync");

	return @io_methods;
}


=item TestAio::configure()

Prepare a cluster for AIO test

=cut

sub configure
{
	my $node = shift;

	$node->append_conf(
		'postgresql.conf', qq(
shared_preload_libraries=test_aio
log_min_messages = 'DEBUG3'
log_statement=all
log_error_verbosity=default
restart_after_crash=false
temp_buffers=100
));

}

1;
