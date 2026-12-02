package main

import (
	pb "github.com/db-branch/db-branch/pkg/ext/proto/runtime/v1"
)

// releases are MongoDB Community Server Linux tarballs whose detached OpenPGP
// signatures (.tgz.sig) were verified against MongoDB's pinned Release Signing
// Keys (7.0, 8.0/8.3, 9.0) and pinned by SHA-256 and exact byte size.
var releases = []*pb.CatalogEntry{
	// MongoDB 9.0 LTS (EOL Oct 2031)
	{
		Version: "9.0.8", Platform: "amd64/ubuntu-24.04", Size: 155666585,
		Url:    "https://fastdl.mongodb.org/linux/mongodb-linux-x86_64-ubuntu2404-9.0.8.tgz",
		Sha256: "834da9b0eb7cd5dcd95f69a56f3a249505307e12026f7b0951d5e502dde4b26a",
	},
	{
		Version: "9.0.8", Platform: "arm64/ubuntu-24.04", Size: 145504776,
		Url:    "https://fastdl.mongodb.org/linux/mongodb-linux-aarch64-ubuntu2404-9.0.8.tgz",
		Sha256: "7e3c23757d0cc13c44a8b8cd579956f9dfb36fbf279d774a1bae9f92ea479097",
	},
	{
		Version: "9.0.8", Platform: "amd64/ubuntu-26.04", Size: 155826190,
		Url:    "https://fastdl.mongodb.org/linux/mongodb-linux-x86_64-ubuntu2604-9.0.8.tgz",
		Sha256: "9d5016b377f40b7f9562cccf0956b3f3375be62fef1edbecc7680939ea2976bf",
	},
	{
		Version: "9.0.8", Platform: "arm64/ubuntu-26.04", Size: 145582098,
		Url:    "https://fastdl.mongodb.org/linux/mongodb-linux-aarch64-ubuntu2604-9.0.8.tgz",
		Sha256: "d344853634f9ef9819fee5ac5478a95ac59f512e02aa7edc51f217020f85cd6e",
	},
	// MongoDB 8.3 (May 2026 release)
	{
		Version: "8.3.17", Platform: "amd64/ubuntu-24.04", Size: 91614436,
		Url:    "https://fastdl.mongodb.org/linux/mongodb-linux-x86_64-ubuntu2404-8.3.17.tgz",
		Sha256: "20d3027283f08569ac95042b43d3cb52ac1c3b092e5af07273ab7c89378af8fa",
	},
	{
		Version: "8.3.17", Platform: "arm64/ubuntu-24.04", Size: 85095203,
		Url:    "https://fastdl.mongodb.org/linux/mongodb-linux-aarch64-ubuntu2404-8.3.17.tgz",
		Sha256: "8ef989205cc78977f045d3dc02210b04997125af3efadc1f0863fca6de48f6aa",
	},
	// MongoDB 8.0 LTS (EOL Oct 2029)
	{
		Version: "8.0.38", Platform: "amd64/ubuntu-24.04", Size: 105803359,
		Url:    "https://fastdl.mongodb.org/linux/mongodb-linux-x86_64-ubuntu2404-8.0.38.tgz",
		Sha256: "2885d4382bd47b96bfaf3edc7dec0ef44463e3e2a79479f584d20deb6182cda9",
	},
	{
		Version: "8.0.38", Platform: "arm64/ubuntu-24.04", Size: 99529198,
		Url:    "https://fastdl.mongodb.org/linux/mongodb-linux-aarch64-ubuntu2404-8.0.38.tgz",
		Sha256: "178f6a9ef70637626f44f9edda779848bb8c72000cd5f8f46c9eb5b2aa1d26d7",
	},
	{
		Version: "8.0.37", Platform: "amd64/ubuntu-24.04", Size: 105803363,
		Url:    "https://fastdl.mongodb.org/linux/mongodb-linux-x86_64-ubuntu2404-8.0.37.tgz",
		Sha256: "d33c114ab42f4a2424028a025b5d54b63a073193f087118f32a7d922bb43ecc0",
	},
	// MongoDB 7.0 LTS (EOL Aug 2027; uses ubuntu2204 tarball)
	{
		Version: "7.0.48", Platform: "amd64/ubuntu-24.04", Size: 87260049,
		Url:    "https://fastdl.mongodb.org/linux/mongodb-linux-x86_64-ubuntu2204-7.0.48.tgz",
		Sha256: "0412c4e1fad0ae2bb6503ba79c5bdcbd71b09c8a71e04f9173f28d40d101916b",
	},
	{
		Version: "7.0.48", Platform: "arm64/ubuntu-24.04", Size: 82217589,
		Url:    "https://fastdl.mongodb.org/linux/mongodb-linux-aarch64-ubuntu2204-7.0.48.tgz",
		Sha256: "d29f05cc63488d0a646fb91b2745b4c20c9af63914a1fa4830434c21387bc23d",
	},
	{
		Version: "7.0.48", Platform: "amd64/ubuntu-22.04", Size: 87260049,
		Url:    "https://fastdl.mongodb.org/linux/mongodb-linux-x86_64-ubuntu2204-7.0.48.tgz",
		Sha256: "0412c4e1fad0ae2bb6503ba79c5bdcbd71b09c8a71e04f9173f28d40d101916b",
	},
	{
		Version: "7.0.48", Platform: "arm64/ubuntu-22.04", Size: 82217589,
		Url:    "https://fastdl.mongodb.org/linux/mongodb-linux-aarch64-ubuntu2204-7.0.48.tgz",
		Sha256: "d29f05cc63488d0a646fb91b2745b4c20c9af63914a1fa4830434c21387bc23d",
	},
}
