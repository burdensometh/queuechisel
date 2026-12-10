package work

// InputIdentity identifies one immutable generation of the render input.
//
// Generation is the process-local, monotonically increasing generation number
// (the startup input is generation 1). SHA256 is the hex digest of the full
// input bytes and Size is its byte length, so a receipt or artifact record can
// name the exact content a render job read.
type InputIdentity struct {
	Generation uint64 `json:"generation"`
	Size       int64  `json:"size"`
	SHA256     string `json:"sha256"`
}

// Valid reports whether the identity carries a complete content fingerprint.
func (i InputIdentity) Valid() bool {
	return i.Generation != 0 && i.Size >= 0 && len(i.SHA256) == 64
}
