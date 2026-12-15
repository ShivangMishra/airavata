/**
*
* Licensed to the Apache Software Foundation (ASF) under one
* or more contributor license agreements. See the NOTICE file
* distributed with this work for additional information
* regarding copyright ownership. The ASF licenses this file
* to you under the Apache License, Version 2.0 (the
* "License"); you may not use this file except in compliance
* with the License. You may obtain a copy of the License at
*
* http://www.apache.org/licenses/LICENSE-2.0
*
* Unless required by applicable law or agreed to in writing,
* software distributed under the License is distributed on an
* "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
* KIND, either express or implied. See the License for the
* specific language governing permissions and limitations
* under the License.
 */

package transfer

import (
	"encoding/base64"
	"encoding/binary"
	"fmt"

	"github.com/apache/airavata/internal/storage"
)

const mib = 1 << 20

// PartSize is max(minimum, ceil(size/max parts)) rounded up to a MiB, refusing an object the provider cannot hold.
func PartSize(size int64, limits storage.PartLimits) (partSize int64, parts int, err error) {
	if size < 0 {
		return 0, 0, storage.Wrap(storage.ErrInvalid, "plan parts", "", storage.Reason("object size is unknown"))
	}
	if limits.MaxObjectSize > 0 && size > limits.MaxObjectSize {
		return 0, 0, storage.Wrap(storage.ErrUnsupported, "plan parts", "",
			storage.Reason(fmt.Sprintf("object of %d bytes exceeds the storage's maximum of %d bytes", size, limits.MaxObjectSize)))
	}
	partSize = max(limits.MinPartSize, 1)
	if limits.MaxParts > 0 {
		partSize = max(partSize, (size+int64(limits.MaxParts)-1)/int64(limits.MaxParts))
	}
	partSize = (partSize + mib - 1) / mib * mib
	if size == 0 {
		return partSize, 1, nil
	}
	parts = int((size + partSize - 1) / partSize)
	if limits.MaxParts > 0 && parts > limits.MaxParts {
		return 0, 0, storage.Wrap(storage.ErrUnsupported, "plan parts", "",
			storage.Reason(fmt.Sprintf("object of %d bytes needs %d parts, above the limit of %d", size, parts, limits.MaxParts)))
	}
	return partSize, parts, nil
}

// castagnoliReversed is the reflected CRC-32C polynomial.
const castagnoliReversed = 0x82F63B78

// crc32cCombine returns crc(A||B) from crc(A), crc(B) and len(B), as zlib's crc32_combine does.
func crc32cCombine(crc1, crc2 uint32, len2 int64) uint32 {
	if len2 <= 0 {
		return crc1
	}
	var even, odd [32]uint32
	odd[0] = castagnoliReversed
	row := uint32(1)
	for n := 1; n < 32; n++ {
		odd[n] = row
		row <<= 1
	}
	gf2Square(&even, &odd)
	gf2Square(&odd, &even)
	for {
		gf2Square(&even, &odd)
		if len2&1 != 0 {
			crc1 = gf2Times(&even, crc1)
		}
		len2 >>= 1
		if len2 == 0 {
			break
		}
		gf2Square(&odd, &even)
		if len2&1 != 0 {
			crc1 = gf2Times(&odd, crc1)
		}
		len2 >>= 1
		if len2 == 0 {
			break
		}
	}
	return crc1 ^ crc2
}

func gf2Times(mat *[32]uint32, vec uint32) uint32 {
	var sum uint32
	for i := 0; vec != 0; i, vec = i+1, vec>>1 {
		if vec&1 != 0 {
			sum ^= mat[i]
		}
	}
	return sum
}

func gf2Square(square, mat *[32]uint32) {
	for n := range 32 {
		square[n] = gf2Times(mat, mat[n])
	}
}

func encodeCRC32C(v uint32) string {
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], v)
	return base64.StdEncoding.EncodeToString(b[:])
}

func decodeCRC32C(s string) (uint32, error) {
	b, err := base64.StdEncoding.DecodeString(s)
	if err != nil || len(b) != 4 {
		return 0, fmt.Errorf("malformed CRC32C %q", s)
	}
	return binary.BigEndian.Uint32(b), nil
}
