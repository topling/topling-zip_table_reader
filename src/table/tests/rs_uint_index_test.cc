// Copyright (c) 2026-present, Topling Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
//
// Regression test for UintIndex with a common prefix longer than 32 bytes.
//
// UintIndex stores commonPrefixLen_ = keyPrefixLen + common prefix of the
// subkeys, and FindT() used to require commonPrefixLen_ <= 32 because it
// compared the prefix with a helper limited to 32 bytes. A fixed length key
// whose leading bytes are all equal (an index on a long, highly repetitive
// key) easily exceeds 32, and the debug assert aborted every lookup.

#include <cstdint>
#include <string>

#include "db/db_test_util.h"
#include "port/stack_trace.h"
#include "rocksdb/db.h"
#include "rocksdb/options.h"
#include "table/top_zip_table.h"

namespace ROCKSDB_NAMESPACE {
namespace {

std::string LongPrefixKey(const std::string& prefix, uint32_t suffix) {
  std::string key = prefix;
  char buf[4] = {static_cast<char>(suffix >> 24),
                 static_cast<char>(suffix >> 16),
                 static_cast<char>(suffix >> 8),
                 static_cast<char>(suffix)};
  key.append(buf, sizeof(buf));
  return key;
}

}  // namespace

class UintIndexLongPrefixTest : public DBTestBase {
 public:
  UintIndexLongPrefixTest()
      : DBTestBase("uint_index_long_prefix_test", /*env_do_fsync=*/false) {}
};

// All keys share a 40 byte prefix. Since the remaining 4 bytes are a dense
// uint32 range, COIndex::SelectFactory picks UintIndex_AllOne, whose
// commonPrefixLen_ (40) is larger than the 32 bytes FindT() used to support.
TEST_F(UintIndexLongPrefixTest, PointGetWithLongCommonPrefix) {
  Options options = CurrentOptions();
  ToplingZipTableOptions tzto;
  tzto.keyPrefixLen = 0;
  tzto.enableUintIndex = true;
  options.table_factory = NewToplingZipTableFactory(tzto);
  DestroyAndReopen(options);

  const std::string prefix(40, 'a');
  const uint32_t kNum = 200;
  for (uint32_t i = 0; i < kNum; ++i) {
    ASSERT_OK(Put(LongPrefixKey(prefix, i), "v"));
  }
  ASSERT_OK(Flush());

  for (uint32_t i = 0; i < kNum; ++i) {
    ASSERT_EQ("v", Get(LongPrefixKey(prefix, i)));
  }

  // A key which only shares the first 32 bytes with the common prefix must not
  // be served from the dense uint index.
  std::string other = prefix;
  other[35] = 'b';
  std::string value;
  Status s = db_->Get(ReadOptions(), LongPrefixKey(other, 7), &value);
  ASSERT_TRUE(s.IsNotFound()) << s.ToString();
}

}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
