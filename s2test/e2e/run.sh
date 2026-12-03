#!/bin/sh
set -eu

ENDPOINT="http://s2:9000"
ENDPOINT_MEM="http://s2-mem:9000"
ENDPOINT_USERS="http://s2-users:9000"

aws_s3() {
  aws s3 --endpoint-url "$ENDPOINT" "$@"
}

aws_s3api() {
  aws s3api --endpoint-url "$ENDPOINT" "$@"
}

wait_for_server() {
  name="$1"
  ep="$2"
  echo "==> Waiting for $name..."
  i=0
  while [ "$i" -lt 30 ]; do
    if aws s3api --endpoint-url "$ep" list-buckets >/dev/null 2>&1; then
      echo "    $name is ready."
      return 0
    fi
    i=$((i + 1))
    sleep 1
  done
  echo "FAIL: $name did not become ready"
  exit 1
}

wait_for_server_as() {
  name="$1"
  key="$2"
  secret="$3"
  ep="$4"
  echo "==> Waiting for $name..."
  i=0
  while [ "$i" -lt 30 ]; do
    if AWS_ACCESS_KEY_ID="$key" AWS_SECRET_ACCESS_KEY="$secret" \
        aws s3api --endpoint-url "$ep" list-buckets >/dev/null 2>&1; then
      echo "    $name is ready."
      return 0
    fi
    i=$((i + 1))
    sleep 1
  done
  echo "FAIL: $name did not become ready"
  exit 1
}

wait_for_server "s2 (osfs)" "$ENDPOINT"
wait_for_server "s2-mem" "$ENDPOINT_MEM"
wait_for_server_as "s2-users" "rootkey" "rootsecret" "$ENDPOINT_USERS"
wait_for_server "s2-vhost" "http://s2.test:9000"

passed=0
failed=0

run_test() {
  name="$1"
  shift
  printf "  TEST %s ... " "$name"
  if "$@" >/dev/null 2>&1; then
    echo "PASS"
    passed=$((passed + 1))
  else
    echo "FAIL"
    failed=$((failed + 1))
  fi
}

echo "==> Running E2E tests..."

# Bucket operations
run_test "CreateBucket" aws_s3api create-bucket --bucket test-bucket

run_test "ListBuckets" sh -c '
  out=$(aws s3api --endpoint-url "'"$ENDPOINT"'" list-buckets --query "Buckets[].Name" --output text)
  echo "$out" | grep -q "test-bucket"
'

run_test "HeadBucket" aws_s3api head-bucket --bucket test-bucket

# Object operations
run_test "PutObject" sh -c 'echo -n "hello e2e" | aws s3 --endpoint-url "'"$ENDPOINT"'" cp - s3://test-bucket/hello.txt'

run_test "GetObject" sh -c '
  out=$(aws s3 --endpoint-url "'"$ENDPOINT"'" cp s3://test-bucket/hello.txt -)
  [ "$out" = "hello e2e" ]
'

run_test "HeadObject" aws_s3api head-object --bucket test-bucket --key hello.txt

run_test "CopyObject" aws_s3api copy-object \
  --bucket test-bucket \
  --key copied.txt \
  --copy-source test-bucket/hello.txt

run_test "GetCopiedObject" sh -c '
  out=$(aws s3 --endpoint-url "'"$ENDPOINT"'" cp s3://test-bucket/copied.txt -)
  [ "$out" = "hello e2e" ]
'

# Above the CLI's 8 MB threshold, cp reads the source's tags, then copies it with UploadPartCopy.
run_test "ServerSideMultipartCopy" sh -c '
  EP="'"$ENDPOINT"'"
  set -e
  head -c 20000000 /dev/urandom > /tmp/big-src.bin
  aws s3 --endpoint-url "$EP" cp /tmp/big-src.bin s3://test-bucket/big-src.bin
  aws s3 --endpoint-url "$EP" cp s3://test-bucket/big-src.bin s3://test-bucket/big-copy.bin
  aws s3 --endpoint-url "$EP" cp s3://test-bucket/big-copy.bin /tmp/big-copy.bin
  # The image has no cmp.
  [ "$(sha256sum < /tmp/big-src.bin)" = "$(sha256sum < /tmp/big-copy.bin)" ]
  aws s3 --endpoint-url "$EP" rm s3://test-bucket/big-src.bin
  aws s3 --endpoint-url "$EP" rm s3://test-bucket/big-copy.bin
'

# List objects
run_test "ListObjects" sh -c '
  out=$(aws s3api --endpoint-url "'"$ENDPOINT"'" list-objects-v2 --bucket test-bucket --query "Contents[].Key" --output text)
  echo "$out" | grep -q "hello.txt"
  echo "$out" | grep -q "copied.txt"
'

# Delete operations
run_test "DeleteObject" aws_s3api delete-object --bucket test-bucket --key copied.txt

run_test "DeleteObjects" aws_s3api delete-objects --bucket test-bucket \
  --delete '{"Objects":[{"Key":"hello.txt"}],"Quiet":true}'

# Multipart upload
run_test "MultipartUpload" sh -c '
  EP="'"$ENDPOINT"'"

  upload_id=$(aws s3api --endpoint-url "$EP" create-multipart-upload \
    --bucket test-bucket --key large.bin --query "UploadId" --output text)

  printf "part1data" > /tmp/part1.bin
  printf "part2data" > /tmp/part2.bin

  etag1=$(aws s3api --endpoint-url "$EP" upload-part \
    --bucket test-bucket --key large.bin --upload-id "$upload_id" \
    --part-number 1 --body /tmp/part1.bin --query "ETag" --output text)

  etag2=$(aws s3api --endpoint-url "$EP" upload-part \
    --bucket test-bucket --key large.bin --upload-id "$upload_id" \
    --part-number 2 --body /tmp/part2.bin --query "ETag" --output text)

  aws s3api --endpoint-url "$EP" complete-multipart-upload \
    --bucket test-bucket --key large.bin --upload-id "$upload_id" \
    --multipart-upload "{\"Parts\":[{\"PartNumber\":1,\"ETag\":$etag1},{\"PartNumber\":2,\"ETag\":$etag2}]}"

  out=$(aws s3 --endpoint-url "$EP" cp s3://test-bucket/large.bin -)
  [ "$out" = "part1datapart2data" ]
'

run_test "ListMultipartUploadsAndParts" sh -c '
  EP="'"$ENDPOINT"'"
  set -e
  upload_id=$(aws s3api --endpoint-url "$EP" create-multipart-upload \
    --bucket test-bucket --key listed.bin --query "UploadId" --output text)
  printf "listed" > /tmp/listed.bin
  etag=$(aws s3api --endpoint-url "$EP" upload-part \
    --bucket test-bucket --key listed.bin --upload-id "$upload_id" \
    --part-number 1 --body /tmp/listed.bin --query "ETag" --output text)

  out=$(aws s3api --endpoint-url "$EP" list-multipart-uploads \
    --bucket test-bucket --prefix listed.bin --query "Uploads[].UploadId" --output text)
  [ "$out" = "$upload_id" ]

  out=$(aws s3api --endpoint-url "$EP" list-parts \
    --bucket test-bucket --key listed.bin --upload-id "$upload_id" \
    --query "Parts[].[PartNumber,ETag,Size]" --output text)
  [ "$out" = "$(printf "1\t%s\t6" "$etag")" ]

  aws s3api --endpoint-url "$EP" abort-multipart-upload \
    --bucket test-bucket --key listed.bin --upload-id "$upload_id"
  out=$(aws s3api --endpoint-url "$EP" list-multipart-uploads \
    --bucket test-bucket --prefix listed.bin --query "Uploads[].UploadId" --output text)
  ! echo "$out" | grep -q "$upload_id"
'

# Listing nonexistent / trailing-slash prefixes (regression for ListAfter bug)
run_test "ListNonexistentPrefix" sh -c '
  EP="'"$ENDPOINT"'"
  out=$(aws s3 --endpoint-url "$EP" ls s3://test-bucket/no-such-dir/ 2>&1)
  # Should succeed and produce no output
  [ -z "$out" ]
'

run_test "ListPrefixWithTrailingSlash" sh -c '
  EP="'"$ENDPOINT"'"
  echo -n "x" | aws s3 --endpoint-url "$EP" cp - s3://test-bucket/sub/a.txt
  echo -n "y" | aws s3 --endpoint-url "$EP" cp - s3://test-bucket/sub/b.txt
  out=$(aws s3 --endpoint-url "$EP" ls s3://test-bucket/sub/)
  echo "$out" | grep -q "a.txt"
  echo "$out" | grep -q "b.txt"
'

# Non-directory-aligned S3 prefix matching (e.g. "im" matches "images/")
run_test "ListPartialPrefixMatchesSubdir" sh -c '
  EP="'"$ENDPOINT"'"
  echo -n "1" | aws s3 --endpoint-url "$EP" cp - s3://test-bucket/images/a.png
  echo -n "2" | aws s3 --endpoint-url "$EP" cp - s3://test-bucket/images/b.png
  # list-objects-v2 with prefix=im delimiter=/ should return CommonPrefix images/
  out=$(aws s3api --endpoint-url "$EP" list-objects-v2 \
    --bucket test-bucket --prefix im --delimiter / \
    --query "CommonPrefixes[].Prefix" --output text)
  [ "$out" = "images/" ]
'

run_test "ListDirAndPartialFilename" sh -c '
  EP="'"$ENDPOINT"'"
  # prefix=images/a delimiter=/ should return only images/a.png in Contents
  out=$(aws s3api --endpoint-url "$EP" list-objects-v2 \
    --bucket test-bucket --prefix images/a --delimiter / \
    --query "Contents[].Key" --output text)
  [ "$out" = "images/a.png" ]
'

# A prefix goes away with its last object, as on S3 (#310)
run_test "ListOmitsEmptiedPrefix" sh -c '
  EP="'"$ENDPOINT"'"
  echo -n "a" | aws s3 --endpoint-url "$EP" cp - s3://test-bucket/FOLDER/a.txt
  echo -n "b" | aws s3 --endpoint-url "$EP" cp - s3://test-bucket/FOLDER/sub/b.txt
  aws s3 --endpoint-url "$EP" ls s3://test-bucket/ | grep -q "PRE FOLDER/" &&
  aws s3 --endpoint-url "$EP" rm s3://test-bucket/FOLDER/ --recursive &&
  out=$(aws s3 --endpoint-url "$EP" ls s3://test-bucket/) &&
  ! echo "$out" | grep -q "PRE FOLDER/"
'

# A directory marker, a zero-byte key ending in "/", is an object of its own, as on S3 (#531)
run_test "DirMarker_PutAndHead" sh -c '
  EP="'"$ENDPOINT"'"
  aws s3api --endpoint-url "$EP" put-object --bucket test-bucket --key marked/ &&
  out=$(aws s3api --endpoint-url "$EP" head-object --bucket test-bucket --key marked/ --query ContentLength --output text) &&
  [ "$out" = "0" ]
'

run_test "DirMarker_ListedBeforeItsKeys" sh -c '
  EP="'"$ENDPOINT"'"
  echo -n "a" | aws s3 --endpoint-url "$EP" cp - s3://test-bucket/marked/a.txt &&
  out=$(aws s3api --endpoint-url "$EP" list-objects-v2 --bucket test-bucket --prefix marked/ --query "Contents[].Key" --output text) &&
  [ "$out" = "$(printf "marked/\tmarked/a.txt")" ]
'

run_test "DirMarker_FoldsIntoItsPrefix" sh -c '
  EP="'"$ENDPOINT"'"
  out=$(aws s3api --endpoint-url "$EP" list-objects-v2 --bucket test-bucket --delimiter / --query "CommonPrefixes[].Prefix" --output text) &&
  echo "$out" | grep -qw "marked/"
'

# fs keeps no body under a marker; S3 would store one.
run_test "DirMarker_BodyRefusedOnFS" sh -c '
  EP="'"$ENDPOINT"'"
  printf x > /tmp/marker-body &&
  ! aws s3api --endpoint-url "$EP" put-object --bucket test-bucket --key with-body/ --body /tmp/marker-body
'

run_test "DirMarker_DeleteLeavesItsKeys" sh -c '
  EP="'"$ENDPOINT"'"
  aws s3api --endpoint-url "$EP" delete-object --bucket test-bucket --key marked/ &&
  ! aws s3api --endpoint-url "$EP" head-object --bucket test-bucket --key marked/ &&
  aws s3api --endpoint-url "$EP" head-object --bucket test-bucket --key marked/a.txt &&
  aws s3 --endpoint-url "$EP" rm s3://test-bucket/marked/ --recursive
'

# Metadata operations
run_test "PutObjectWithMetadata" sh -c '
  EP="'"$ENDPOINT"'"
  printf "meta body" > /tmp/meta.txt
  aws s3api --endpoint-url "$EP" put-object \
    --bucket test-bucket --key meta.txt --body /tmp/meta.txt \
    --metadata key1=val1,key2=val2
  out=$(aws s3api --endpoint-url "$EP" head-object --bucket test-bucket --key meta.txt --query "Metadata" --output json)
  echo "$out" | grep -q "val1"
  echo "$out" | grep -q "val2"
'

run_test "CopyObjectPreservesMetadata" sh -c '
  EP="'"$ENDPOINT"'"
  aws s3api --endpoint-url "$EP" copy-object \
    --bucket test-bucket --key meta-copy.txt \
    --copy-source test-bucket/meta.txt
  out=$(aws s3api --endpoint-url "$EP" head-object --bucket test-bucket --key meta-copy.txt --query "Metadata" --output json)
  echo "$out" | grep -q "val1"
  echo "$out" | grep -q "val2"
'

run_test "CopyObjectReplaceMetadata" sh -c '
  EP="'"$ENDPOINT"'"
  aws s3api --endpoint-url "$EP" copy-object \
    --bucket test-bucket --key meta-replaced.txt \
    --copy-source test-bucket/meta.txt \
    --metadata-directive REPLACE \
    --metadata newkey=newval
  out=$(aws s3api --endpoint-url "$EP" head-object --bucket test-bucket --key meta-replaced.txt --query "Metadata" --output json)
  echo "$out" | grep -q "newval"
  # Original metadata should NOT be present
  ! echo "$out" | grep -q "val1"
'

# Presigned URL (query-string SigV4)
run_test "PresignedGetObject" sh -c '
  EP="'"$ENDPOINT"'"
  echo -n "presigned body" | aws s3 --endpoint-url "$EP" cp - s3://test-bucket/presigned.txt
  url=$(aws s3 presign --endpoint-url "$EP" s3://test-bucket/presigned.txt --expires-in 300)
  out=$(curl -sS -f "$url")
  [ "$out" = "presigned body" ]
'

run_test "PresignedGetObject_TamperedSignatureRejected" sh -c '
  EP="'"$ENDPOINT"'"
  url=$(aws s3 presign --endpoint-url "$EP" s3://test-bucket/presigned.txt --expires-in 300)
  tampered=$(echo "$url" | sed "s/X-Amz-Signature=[0-9a-f]*/X-Amz-Signature=deadbeef/")
  status=$(curl -sS -o /dev/null -w "%{http_code}" "$tampered")
  [ "$status" = "403" ]
'

# A console upload past net/http's 32 MiB form memory is spooled to /tmp, which the image must provide (#358).
run_test "ConsoleUploadSpooledToTmp" sh -c '
  set -e
  head -c 34603008 /dev/zero > /tmp/console-big.bin
  status=$(curl -sS -o /dev/null -w "%{http_code}" -u testkey:testsecret -H "HX-Request: true" \
    -F "prefix=" -F "file=@/tmp/console-big.bin" http://s2:9001/buckets/test-bucket/upload)
  [ "$status" = "200" ]
  size=$(aws s3api --endpoint-url "'"$ENDPOINT"'" head-object --bucket test-bucket --key console-big.bin --query ContentLength --output text)
  [ "$size" = "34603008" ]
'

# === Memfs backend ===
# Verify that the memfs default upload cap (16 MiB) is enforced end-to-end,
# and that the streaming CompleteMultipartUpload assembly works on the
# in-memory backend.

run_test "Memfs_CreateBucket" sh -c '
  aws s3api --endpoint-url "'"$ENDPOINT_MEM"'" create-bucket --bucket mem-bucket
'

run_test "Memfs_SmallUploadSucceeds" sh -c '
  dd if=/dev/zero of=/tmp/small.bin bs=1024 count=1024 2>/dev/null
  aws s3api --endpoint-url "'"$ENDPOINT_MEM"'" put-object \
    --bucket mem-bucket --key small.bin --body /tmp/small.bin
'

run_test "Memfs_LargeUploadRejected" sh -c '
  dd if=/dev/zero of=/tmp/large.bin bs=1048576 count=17 2>/dev/null
  # Expect the put-object call to fail because 17 MiB > 16 MiB default cap.
  ! aws s3api --endpoint-url "'"$ENDPOINT_MEM"'" put-object \
    --bucket mem-bucket --key large.bin --body /tmp/large.bin
'

run_test "Memfs_MultipartUploadStreams" sh -c '
  EP="'"$ENDPOINT_MEM"'"
  set -e
  # 10 MiB stays under the 16 MiB memfs cap while still exceeding the AWS CLI
  # multipart_threshold (8 MiB), so this exercises the streaming
  # CompleteMultipartUpload assembly on the in-memory backend.
  dd if=/dev/urandom of=/tmp/mp.bin bs=1048576 count=10 2>/dev/null
  aws s3 --endpoint-url "$EP" cp /tmp/mp.bin s3://mem-bucket/mp.bin
  aws s3 --endpoint-url "$EP" cp s3://mem-bucket/mp.bin /tmp/mp.out
  src=$(sha256sum /tmp/mp.bin | cut -d" " -f1)
  dst=$(sha256sum /tmp/mp.out | cut -d" " -f1)
  [ "$src" = "$dst" ]
'

run_test "Memfs_DirMarker" sh -c '
  EP="'"$ENDPOINT_MEM"'"
  aws s3api --endpoint-url "$EP" put-object --bucket mem-bucket --key marked/ &&
  out=$(aws s3api --endpoint-url "$EP" list-objects-v2 --bucket mem-bucket --prefix marked/ --query "Contents[].Key" --output text) &&
  [ "$out" = "marked/" ] &&
  aws s3api --endpoint-url "$EP" delete-object --bucket mem-bucket --key marked/ &&
  ! aws s3api --endpoint-url "$EP" head-object --bucket mem-bucket --key marked/
'

# === Multi-user auth + IAM policy (s2-users) ===
# rootkey has no Policy attached (legacy full-access user); readonlykey is
# restricted to s3:ListBucket / s3:GetObject via the policy in
# users-config.json (mirrors the read-only example from
# https://github.com/mojatter/s2/issues/162). ListBuckets (GET /) doesn't
# require an up-front s3:ListAllMyBuckets Allow in s2 -- it defers and
# returns whatever FilterBucketNames' per-bucket s3:ListBucket check
# allows, unless the policy carries an explicit Deny on
# s3:ListAllMyBuckets, which still hard-blocks the endpoint.

run_test "Users_RootCreateBucket" sh -c '
  AWS_ACCESS_KEY_ID=rootkey AWS_SECRET_ACCESS_KEY=rootsecret \
    aws s3api --endpoint-url "'"$ENDPOINT_USERS"'" create-bucket --bucket users-bucket
'

run_test "Users_RootPutObject" sh -c '
  echo -n "root-owned object" | \
  AWS_ACCESS_KEY_ID=rootkey AWS_SECRET_ACCESS_KEY=rootsecret \
    aws s3 --endpoint-url "'"$ENDPOINT_USERS"'" cp - s3://users-bucket/hello.txt
'

run_test "Users_ReadOnlyListBuckets" sh -c '
  out=$(AWS_ACCESS_KEY_ID=readonlykey AWS_SECRET_ACCESS_KEY=readonlysecret \
    aws s3api --endpoint-url "'"$ENDPOINT_USERS"'" list-buckets --query "Buckets[].Name" --output text)
  echo "$out" | grep -q "users-bucket"
'

run_test "Users_ReadOnlyListBucket" sh -c '
  out=$(AWS_ACCESS_KEY_ID=readonlykey AWS_SECRET_ACCESS_KEY=readonlysecret \
    aws s3api --endpoint-url "'"$ENDPOINT_USERS"'" list-objects-v2 --bucket users-bucket --query "Contents[].Key" --output text)
  echo "$out" | grep -q "hello.txt"
'

run_test "Users_ReadOnlyGetObject" sh -c '
  out=$(AWS_ACCESS_KEY_ID=readonlykey AWS_SECRET_ACCESS_KEY=readonlysecret \
    aws s3 --endpoint-url "'"$ENDPOINT_USERS"'" cp s3://users-bucket/hello.txt -)
  [ "$out" = "root-owned object" ]
'

run_test "Users_ReadOnlyPutObjectDenied" sh -c '
  ! echo -n "should not be allowed" | \
  AWS_ACCESS_KEY_ID=readonlykey AWS_SECRET_ACCESS_KEY=readonlysecret \
    aws s3 --endpoint-url "'"$ENDPOINT_USERS"'" cp - s3://users-bucket/denied.txt
'

run_test "Users_ReadOnlyDeleteObjectDenied" sh -c '
  ! AWS_ACCESS_KEY_ID=readonlykey AWS_SECRET_ACCESS_KEY=readonlysecret \
    aws s3api --endpoint-url "'"$ENDPOINT_USERS"'" delete-object --bucket users-bucket --key hello.txt
'

run_test "Users_ReadOnlyCreateBucketDenied" sh -c '
  ! AWS_ACCESS_KEY_ID=readonlykey AWS_SECRET_ACCESS_KEY=readonlysecret \
    aws s3api --endpoint-url "'"$ENDPOINT_USERS"'" create-bucket --bucket should-not-exist
'

run_test "Users_UnknownAccessKeyRejected" sh -c '
  ! AWS_ACCESS_KEY_ID=nosuchkey AWS_SECRET_ACCESS_KEY=whatever \
    aws s3api --endpoint-url "'"$ENDPOINT_USERS"'" list-buckets
'

# s3:ListBucket no longer covers the multipart listings.
run_test "Users_ReadOnlyMultipartListingsDenied" sh -c '
  EP="'"$ENDPOINT_USERS"'"
  set -e
  upload_id=$(AWS_ACCESS_KEY_ID=rootkey AWS_SECRET_ACCESS_KEY=rootsecret \
    aws s3api --endpoint-url "$EP" create-multipart-upload \
    --bucket users-bucket --key mp.bin --query "UploadId" --output text)
  # set -e ignores a failing "! cmd", so a denial is asserted explicitly.
  if AWS_ACCESS_KEY_ID=readonlykey AWS_SECRET_ACCESS_KEY=readonlysecret \
    aws s3api --endpoint-url "$EP" list-multipart-uploads --bucket users-bucket; then exit 1; fi
  if AWS_ACCESS_KEY_ID=readonlykey AWS_SECRET_ACCESS_KEY=readonlysecret \
    aws s3api --endpoint-url "$EP" list-parts --bucket users-bucket --key mp.bin --upload-id "$upload_id"; then exit 1; fi
  out=$(AWS_ACCESS_KEY_ID=rootkey AWS_SECRET_ACCESS_KEY=rootsecret \
    aws s3api --endpoint-url "$EP" list-multipart-uploads --bucket users-bucket \
    --query "Uploads[].UploadId" --output text)
  [ "$out" = "$upload_id" ]
  AWS_ACCESS_KEY_ID=rootkey AWS_SECRET_ACCESS_KEY=rootsecret \
    aws s3api --endpoint-url "$EP" abort-multipart-upload \
    --bucket users-bucket --key mp.bin --upload-id "$upload_id"
'

run_test "Users_RootStillHasFullAccess" sh -c '
  AWS_ACCESS_KEY_ID=rootkey AWS_SECRET_ACCESS_KEY=rootsecret \
    aws s3api --endpoint-url "'"$ENDPOINT_USERS"'" delete-object --bucket users-bucket --key hello.txt
'

# Virtual-hosted-style requests on s2-vhost (S2_SERVER_DOMAINS=s2.test); VH_CFG makes the CLI put the bucket in the host.
export VH_EP="http://s2.test:9000" VH_CFG=/tmp/aws-vhost-config
printf '[default]\ns3 =\n  addressing_style = virtual\n' > "$VH_CFG"

run_test "Vhost_CreateBucket" sh -c '
  set -e
  AWS_CONFIG_FILE=$VH_CFG aws --endpoint-url "$VH_EP" s3api create-bucket --bucket vhost-bucket
  out=$(aws --endpoint-url "$VH_EP" s3api list-buckets --query "Buckets[].Name" --output text)
  [ "$out" = "vhost-bucket" ]
'

run_test "Vhost_PutHeadListGet" sh -c '
  set -e
  echo -n "vhost body" | AWS_CONFIG_FILE=$VH_CFG aws --endpoint-url "$VH_EP" s3 cp - s3://vhost-bucket/dir/hello.txt
  AWS_CONFIG_FILE=$VH_CFG aws --endpoint-url "$VH_EP" s3api head-object --bucket vhost-bucket --key dir/hello.txt
  out=$(AWS_CONFIG_FILE=$VH_CFG aws --endpoint-url "$VH_EP" s3api list-objects-v2 --bucket vhost-bucket --prefix dir/ --query "Contents[].Key" --output text)
  [ "$out" = "dir/hello.txt" ]
  out=$(AWS_CONFIG_FILE=$VH_CFG aws --endpoint-url "$VH_EP" s3 cp s3://vhost-bucket/dir/hello.txt -)
  [ "$out" = "vhost body" ]
'

run_test "Vhost_CrossStyle" sh -c '
  set -e
  echo -n "path body" | aws --endpoint-url "$VH_EP" s3 cp - s3://vhost-bucket/path.txt
  out=$(AWS_CONFIG_FILE=$VH_CFG aws --endpoint-url "$VH_EP" s3 cp s3://vhost-bucket/path.txt -)
  [ "$out" = "path body" ]
  out=$(aws --endpoint-url "$VH_EP" s3 cp s3://vhost-bucket/dir/hello.txt -)
  [ "$out" = "vhost body" ]
'

# Before #594 a zero-byte virtual-hosted PutObject created a bucket named after the key.
run_test "Vhost_ZeroBytePutCreatesNoBucket" sh -c '
  set -e
  AWS_CONFIG_FILE=$VH_CFG aws --endpoint-url "$VH_EP" s3api put-object --bucket vhost-bucket --key empty
  out=$(aws --endpoint-url "$VH_EP" s3api list-buckets --query "Buckets[].Name" --output text)
  [ "$out" = "vhost-bucket" ]
  out=$(AWS_CONFIG_FILE=$VH_CFG aws --endpoint-url "$VH_EP" s3api head-object --bucket vhost-bucket --key empty --query ContentLength --output text)
  [ "$out" = "0" ]
'

run_test "Vhost_DeleteObjects" sh -c '
  set -e
  AWS_CONFIG_FILE=$VH_CFG aws --endpoint-url "$VH_EP" s3api delete-objects --bucket vhost-bucket \
    --delete "{\"Objects\":[{\"Key\":\"path.txt\"},{\"Key\":\"empty\"}],\"Quiet\":true}"
  out=$(AWS_CONFIG_FILE=$VH_CFG aws --endpoint-url "$VH_EP" s3api list-objects-v2 --bucket vhost-bucket --query "Contents[].Key" --output text)
  [ "$out" = "dir/hello.txt" ]
'

run_test "Vhost_MultipartLocation" sh -c '
  set -e
  upload_id=$(AWS_CONFIG_FILE=$VH_CFG aws --endpoint-url "$VH_EP" s3api create-multipart-upload \
    --bucket vhost-bucket --key mp.bin --query "UploadId" --output text)
  printf "vhostpart" > /tmp/vhpart.bin
  etag=$(AWS_CONFIG_FILE=$VH_CFG aws --endpoint-url "$VH_EP" s3api upload-part \
    --bucket vhost-bucket --key mp.bin --upload-id "$upload_id" \
    --part-number 1 --body /tmp/vhpart.bin --query "ETag" --output text)
  loc=$(AWS_CONFIG_FILE=$VH_CFG aws --endpoint-url "$VH_EP" s3api complete-multipart-upload \
    --bucket vhost-bucket --key mp.bin --upload-id "$upload_id" \
    --multipart-upload "{\"Parts\":[{\"PartNumber\":1,\"ETag\":$etag}]}" --query Location --output text)
  [ "$loc" = "http://vhost-bucket.s2.test:9000/mp.bin" ]
'

run_test "Vhost_PresignedGetObject" sh -c '
  set -e
  url=$(AWS_CONFIG_FILE=$VH_CFG aws --endpoint-url "$VH_EP" s3 presign s3://vhost-bucket/dir/hello.txt --expires-in 300)
  case "$url" in http://vhost-bucket.s2.test:9000/*) ;; *) exit 1 ;; esac
  out=$(curl -sS -f "$url")
  [ "$out" = "vhost body" ]
  tampered=$(echo "$url" | sed "s/X-Amz-Signature=[0-9a-f]*/X-Amz-Signature=deadbeef/")
  status=$(curl -sS -o /dev/null -w "%{http_code}" "$tampered")
  [ "$status" = "403" ]
'

# On a bucket host the health path is an object key; on the domain itself it is still the health check.
run_test "Vhost_HealthzKey" sh -c '
  set -e
  echo -n "not health" | AWS_CONFIG_FILE=$VH_CFG aws --endpoint-url "$VH_EP" s3 cp - s3://vhost-bucket/healthz
  out=$(AWS_CONFIG_FILE=$VH_CFG aws --endpoint-url "$VH_EP" s3 cp s3://vhost-bucket/healthz -)
  [ "$out" = "not health" ]
  out=$(curl -sS -f "$VH_EP/healthz")
  [ "$out" = "ok" ]
'

# Cleanup
run_test "DeleteBucket" sh -c '
  aws s3 --endpoint-url "'"$ENDPOINT"'" rm s3://test-bucket --recursive
  aws s3api --endpoint-url "'"$ENDPOINT"'" delete-bucket --bucket test-bucket
'

echo ""
echo "==> Results: $passed passed, $failed failed"
[ "$failed" -eq 0 ]
