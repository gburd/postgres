#!/bin/bash
#
# Build and install libxtc, which the server requires, for a CI job.
#
# Usage: install_libxtc.sh PREFIX [CONFIGURE_ARG ...]
#
# Clones the libxtc release named by LIBXTC_VERSION (a tag of
# https://github.com/gburd/libxtc), builds it with its own configure, and
# installs it under PREFIX.  Extra arguments go to configure, for example
# CC="gcc -m32" for a 32-bit build.  The caller adds PREFIX/lib/pkgconfig to
# PKG_CONFIG_PATH.
#
# libxtc is built with the job's CFLAGS and LDFLAGS, so that a sanitizer job
# gets a sanitized libxtc: only then does libxtc tell the sanitizer about each
# switch between fiber stacks, without which it reports every fiber's stack
# as a wild overflow.  A sanitizer also enlarges stack frames past the 4 kB
# limit libxtc's build enforces, so that check is turned off.  When run as
# root on Linux, the script also registers PREFIX/lib with the dynamic
# linker, since the test suites run the server as another user, through su,
# which drops LD_LIBRARY_PATH.

set -euo pipefail

prefix=$1
shift
version=${LIBXTC_VERSION:?LIBXTC_VERSION must name a libxtc release tag}

work=$(mktemp -d)
git clone -q --depth 1 --branch "$version" \
	https://github.com/gburd/libxtc.git "$work"

mkdir "$work/build"
cd "$work/build"
../dist/configure --prefix="$prefix" --enable-shared "$@"
make -j"$(getconf _NPROCESSORS_ONLN)" XTC_FRAME_GATE=
make install XTC_FRAME_GATE=

if [ "$(id -u)" = 0 ] && [ -d /etc/ld.so.conf.d ]; then
	echo "$prefix/lib" > /etc/ld.so.conf.d/libxtc.conf
	ldconfig
fi
