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

package objectstore

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"hash"
	"hash/crc32"
	"io"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go/middleware"
)

// headerChecksums precomputes CRC32/CRC32C of seekable bodies so the SDK sends a header, not an aws-chunked trailer.
func headerChecksums(stack *middleware.Stack) error {
	return stack.Initialize.Add(middleware.InitializeMiddlewareFunc("AiravataHeaderChecksum",
		func(ctx context.Context, in middleware.InitializeInput, next middleware.InitializeHandler) (middleware.InitializeOutput, middleware.Metadata, error) {
			switch p := in.Parameters.(type) {
			case *s3.PutObjectInput:
				if p.ChecksumCRC32 == nil && p.ChecksumCRC32C == nil {
					cp := *p
					if err := precompute(cp.ChecksumAlgorithm, cp.Body, &cp.ChecksumCRC32, &cp.ChecksumCRC32C); err != nil {
						return middleware.InitializeOutput{}, middleware.Metadata{}, err
					}
					in.Parameters = &cp
				}
			case *s3.UploadPartInput:
				if p.ChecksumCRC32 == nil && p.ChecksumCRC32C == nil {
					cp := *p
					if err := precompute(cp.ChecksumAlgorithm, cp.Body, &cp.ChecksumCRC32, &cp.ChecksumCRC32C); err != nil {
						return middleware.InitializeOutput{}, middleware.Metadata{}, err
					}
					in.Parameters = &cp
				}
			}
			return next.HandleInitialize(ctx, in)
		}), middleware.Before)
}

func precompute(alg types.ChecksumAlgorithm, body io.Reader, crc, crcc **string) error {
	rs, ok := body.(io.ReadSeeker)
	if !ok {
		return nil
	}
	var h hash.Hash32
	var dst **string
	switch alg {
	case types.ChecksumAlgorithmCrc32:
		h, dst = crc32.NewIEEE(), crc
	case types.ChecksumAlgorithmCrc32c:
		h, dst = crc32.New(crc32.MakeTable(crc32.Castagnoli)), crcc
	default:
		return nil
	}
	start, err := rs.Seek(0, io.SeekCurrent)
	if err != nil {
		return nil
	}
	if _, err := io.Copy(h, rs); err != nil {
		return err
	}
	if _, err := rs.Seek(start, io.SeekStart); err != nil {
		return err
	}
	*dst = aws.String(base64.StdEncoding.EncodeToString(binary.BigEndian.AppendUint32(nil, h.Sum32())))
	return nil
}
