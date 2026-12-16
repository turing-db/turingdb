xxhash.h and LICENSE are copied unmodified from xxHash v0.8.3:
https://github.com/Cyan4973/xxHash/tree/v0.8.3

sha256(xxhash.h) = 17973c0dc49d9854ca26caa191f0e12f7a424b68858d9a78de3860d959d85e4b

Only the library header is vendored; xxHash's cli/ directory is GPL-2 and must not be
copied here. To update, replace both files with those of a newer release tag.

test/common/HashTest.cpp pins XXH3_64bits on three inputs. The values came from the
python-xxhash package (libxxhash 0.8.4), not from this copy.
