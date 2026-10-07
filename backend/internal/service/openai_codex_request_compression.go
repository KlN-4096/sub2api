package service

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"

	"github.com/gin-gonic/gin"
	"github.com/klauspost/compress/zstd"
)

// codexRequestContentEncoding is the encoding the official Codex client uses
// for Responses request bodies sent to the ChatGPT Codex backend.
const codexRequestContentEncoding = "zstd"

// codexRequestZstdEncoder is shared by all requests. EncodeAll is safe for
// concurrent use; SpeedDefault corresponds to zstd level 3, the level used by
// the official Codex client.
var codexRequestZstdEncoder = sync.OnceValues(func() (*zstd.Encoder, error) {
	return zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedDefault))
})

// codexResponsesEndpoint is the parsed form of chatgptCodexURL.
var codexResponsesEndpoint = sync.OnceValue(func() *url.URL {
	parsed, err := url.Parse(chatgptCodexURL)
	if err != nil {
		panic(fmt.Sprintf("invalid chatgptCodexURL %q: %v", chatgptCodexURL, err))
	}
	return parsed
})

// isCodexResponsesUpstreamRequest reports whether req targets the ChatGPT Codex
// Responses endpoint itself. Sub-paths such as /compact are left unchanged.
func isCodexResponsesUpstreamRequest(req *http.Request) bool {
	if req == nil || req.URL == nil || req.Method != http.MethodPost {
		return false
	}
	endpoint := codexResponsesEndpoint()
	return strings.EqualFold(req.URL.Scheme, endpoint.Scheme) &&
		strings.EqualFold(req.URL.Host, endpoint.Host) &&
		strings.TrimSuffix(req.URL.Path, "/") == endpoint.Path
}

// applyCodexRequestCompression compresses the final body of an upstream request
// to the ChatGPT Codex Responses endpoint with zstd when the account enables it,
// as the official Codex client does when signed in with ChatGPT. It must run
// after every step that reads or rewrites the request body. Requests that
// already carry a Content-Encoding, have no body, or target other endpoints are
// left unchanged.
func applyCodexRequestCompression(req *http.Request, account *Account) error {
	if !account.IsCodexRequestCompressionEnabled() || !isCodexResponsesUpstreamRequest(req) {
		return nil
	}
	if req.GetBody == nil || strings.TrimSpace(req.Header.Get("Content-Encoding")) != "" {
		return nil
	}

	bodyReader, err := req.GetBody()
	if err != nil {
		return fmt.Errorf("read codex request body for compression: %w", err)
	}
	body, err := io.ReadAll(bodyReader)
	_ = bodyReader.Close()
	if err != nil {
		return fmt.Errorf("read codex request body for compression: %w", err)
	}
	if len(body) == 0 {
		return nil
	}

	encoder, err := codexRequestZstdEncoder()
	if err != nil {
		return fmt.Errorf("create zstd encoder: %w", err)
	}
	compressed := encoder.EncodeAll(body, make([]byte, 0, len(body)/4))

	if req.Body != nil {
		_ = req.Body.Close()
	}
	req.Body = io.NopCloser(bytes.NewReader(compressed))
	req.GetBody = func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(compressed)), nil
	}
	req.ContentLength = int64(len(compressed))
	req.Header.Del("Content-Length")
	req.Header.Set("Content-Encoding", codexRequestContentEncoding)
	return nil
}

// 真客户端默认开启 enable_request_compression（16ff14c: features/src/lib.rs:1221-1224，Stable、
// default_enabled=true）：ChatGPT 登录态对 OpenAI provider 的每条 /responses 请求体做 zstd 压缩并带
// Content-Encoding: zstd（core/src/client.rs:1534-1541 responses_request_compression →
// http-client/src/request.rs:192-222，zstd::stream::encode_all(body, 3)）。compact
// （codex-api/src/endpoint/compact.rs 没有 compression）、WS 帧、/models GET 都不压。
//
// 帧头对齐 libzstd 流式编码的默认形态：encode_all 走流式（io::copy 先 ZSTD_e_continue，再 finish），
// 没有 pledged size → 不写内容长度、非 single segment；ZSTD_c_checksumFlag 默认 0 → 无校验和；
// level 3 的 windowLog 21 → 2MB 窗口。即前六个字节固定为 28 b5 2f fd 00 58。klauspost 会按输入大小
// 自选 single segment / 内容长度 / 窗口描述，所以帧头由 normalizeCodexZstdFrameHeader 统一改写；块内容
// （偏移不超过 2MB 窗口）不动，由各自实现决定，不作对齐。
const (
	codexRequestZstdContentEncoding = "zstd"
	codexRequestZstdWindowSize      = 1 << 21
)

var codexRequestZstdEncoders = sync.Pool{New: func() any {
	enc, err := zstd.NewWriter(nil,
		zstd.WithEncoderLevel(zstd.SpeedDefault),
		zstd.WithEncoderCRC(false),
		zstd.WithWindowSize(codexRequestZstdWindowSize),
		zstd.WithSingleSegment(false),
		zstd.WithEncoderConcurrency(1),
		zstd.WithLowerEncoderMem(true),
	)
	if err != nil {
		panic(fmt.Sprintf("codex request zstd encoder: %v", err))
	}
	return enc
}}

// codexRequestBodyCompressionEnabled：双开账号（只可能是 OAuth 类凭据，对应真客户端的 ChatGPT 登录态）
// 且出站 URL 是 /responses。按出站 URL 判定，与顶层字段序同一条规则；/responses/compact 不匹配。
func codexRequestBodyCompressionEnabled(c *gin.Context, account *Account, targetURL string) bool {
	if !codexDeviceWireProfileEnabled(c, account) {
		return false
	}
	parsed, err := url.Parse(targetURL)
	if err != nil {
		return false
	}
	return strings.HasSuffix(strings.TrimRight(parsed.Path, "/"), "/responses")
}

// compressCodexRequestBody 返回上线的请求体字节与 Content-Encoding。不压缩时原样返回、编码为空。
// 调用方继续持有明文 body 供路由提示与诊断日志读取；每次构造（含重试与 failover）独立压缩。
func compressCodexRequestBody(c *gin.Context, account *Account, targetURL string, body []byte) ([]byte, string, error) {
	if len(body) == 0 || !codexRequestBodyCompressionEnabled(c, account, targetURL) {
		return body, "", nil // 空体不压：编码器对空输入返回零字节，真 /responses 也不存在空体
	}
	wire, err := encodeCodexZstdRequestBody(body)
	if err != nil {
		return nil, "", err
	}
	return wire, codexRequestZstdContentEncoding, nil
}

// encodeCodexZstdRequestBody 按真客户端的 zstd 帧形态压缩请求体。
func encodeCodexZstdRequestBody(body []byte) ([]byte, error) {
	enc, ok := codexRequestZstdEncoders.Get().(*zstd.Encoder)
	if !ok {
		return nil, errors.New("codex request zstd encoder pool returned unexpected type")
	}
	defer codexRequestZstdEncoders.Put(enc)
	frame := enc.EncodeAll(body, make([]byte, 0, len(body)/3+64))
	wire, err := normalizeOwnedCodexZstdFrameHeader(frame)
	if err != nil {
		return nil, fmt.Errorf("zstd compress codex request body: %w", err)
	}
	return wire, nil
}

var (
	codexZstdFrameMagic        = []byte{0x28, 0xb5, 0x2f, 0xfd}
	codexZstdStreamFrameHeader = []byte{0x00, 0x58} // FHD：无 FCS / 非 single segment / 无校验和 / 无字典；窗口描述 2^21
)

// normalizeCodexZstdFrameHeader 把编码器写出的帧头换成 libzstd 流式默认帧头，块内容原样保留。
// 编码器窗口固定 2MB，块内偏移不会超过它，所以声明 2MB 窗口且不写内容长度对任何解码器都成立。
func normalizeCodexZstdFrameHeader(frame []byte) ([]byte, error) {
	return normalizeCodexZstdFrameHeaderWithOwnership(frame, false)
}

// Only EncodeAll's newly allocated output is owned. Never rewrite a caller's
// plaintext body or a shared frame in place.
func normalizeOwnedCodexZstdFrameHeader(frame []byte) ([]byte, error) {
	return normalizeCodexZstdFrameHeaderWithOwnership(frame, true)
}

func normalizeCodexZstdFrameHeaderWithOwnership(frame []byte, owned bool) ([]byte, error) {
	magic := len(codexZstdFrameMagic)
	if len(frame) < magic+1 || !bytes.Equal(frame[:magic], codexZstdFrameMagic) {
		return nil, errors.New("unexpected zstd frame magic")
	}
	fhd := frame[magic]
	if fhd&0x1f != 0 { // 字典 ID / 校验和 / 保留位 / 未用位都不是 libzstd 默认形态
		return nil, errors.New("unexpected zstd frame header descriptor flags")
	}
	single := fhd&(1<<5) != 0
	headerLen := 1
	if !single {
		headerLen++ // Window_Descriptor
	}
	switch fhd >> 6 { // Frame_Content_Size_flag
	case 0:
		if single {
			headerLen++
		}
	case 1:
		headerLen += 2
	case 2:
		headerLen += 4
	default:
		headerLen += 8
	}
	if len(frame) < magic+headerLen {
		return nil, errors.New("short zstd frame header")
	}
	if headerLen == len(codexZstdStreamFrameHeader) && bytes.Equal(frame[magic:magic+headerLen], codexZstdStreamFrameHeader) {
		return frame, nil
	}
	if owned {
		// Every accepted frame has at least a two-byte header. The normalized
		// header is never longer, so the block payload can move left in place.
		length := magic + len(codexZstdStreamFrameHeader) + copy(frame[magic+len(codexZstdStreamFrameHeader):], frame[magic+headerLen:])
		copy(frame[magic:], codexZstdStreamFrameHeader)
		return frame[:length], nil
	}
	out := make([]byte, 0, len(frame)-headerLen+len(codexZstdStreamFrameHeader))
	out = append(out, codexZstdFrameMagic...)
	out = append(out, codexZstdStreamFrameHeader...)
	return append(out, frame[magic+headerLen:]...), nil
}
