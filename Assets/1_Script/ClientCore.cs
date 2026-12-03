using System;
using System.IO;
using System.Net.WebSockets;
using System.Threading;
using System.Threading.Tasks;
using UnityEngine;
using UnityEngine.UI;

// 스트리밍 서버(ws://서버주소:5000/stream)에 접속해서
// JPEG 프레임을 받아 Texture2D로 변환하는 클라이언트.
//
// 구조
//  - 수신: 백그라운드 스레드에서 WebSocket 메시지(= JPEG 한 장)를 계속 받는다.
//  - 표시: 메인 스레드(Update)에서 "가장 최근 프레임"만 디코딩한다.
//    수신 속도가 렌더링보다 빨라도 오래된 프레임은 버려지므로 지연이 쌓이지 않는다.
public class ClientCore : MonoBehaviour
{
    [Header("Connection")]
    [Tooltip("스트리밍 엔드포인트 URL. 호스트는 도메인/PC 이름/IP 모두 가능.\n" +
             "http(s):// 로 입력해도 ws(s):// 로 자동 변환된다. 예) http://localhost:5000/stream")]
    [SerializeField] private string serverUrl = "ws://localhost:5000/stream";
    [SerializeField] private bool connectOnStart = true;
    [Tooltip("연결이 끊기면 이 간격(초)으로 재접속을 시도한다. 0 이하이면 재접속하지 않는다.")]
    [SerializeField] private float reconnectInterval = 2f;

    [Header("Output")]
    [Tooltip("수신한 영상을 표시할 RawImage (선택)")]
    [SerializeField] private RawImage targetImage;

    // 비정상적으로 큰 메시지로 메모리가 폭주하는 것을 막기 위한 상한
    private const int MaxFrameBytes = 16 * 1024 * 1024;
    private const int ReceiveChunkSize = 64 * 1024;

    // 디코딩된 최신 프레임. 다른 스크립트에서 이미지 처리용으로 사용한다.
    // (메인 스레드에서만 접근할 것)
    public Texture2D FrameTexture { get; private set; }

    // 새 프레임이 디코딩될 때마다 메인 스레드에서 호출된다.
    public event Action<Texture2D> FrameReceived;

    public bool IsConnected => _isConnected;
    public float ReceiveFps { get; private set; }
    public int LastFrameBytes { get; private set; }

    private CancellationTokenSource _cts;
    private Task _receiveTask;
    private volatile bool _isConnected;

    // 백그라운드 스레드가 채우고 메인 스레드가 가져가는 최신 프레임
    private readonly object _frameLock = new object();
    private byte[] _pendingFrame;

    private AspectRatioFitter _aspectFitter;

    private int _framesSinceLastFpsUpdate;
    private float _fpsTimer;

    private void Start()
    {
        FrameTexture = new Texture2D(2, 2, TextureFormat.RGB24, false);

        if (targetImage != null)
        {
            _aspectFitter = targetImage.GetComponent<AspectRatioFitter>();
        }

        if (connectOnStart)
        {
            Connect();
        }
    }

    public void Connect()
    {
        if (_receiveTask != null && !_receiveTask.IsCompleted)
        {
            return;
        }

        if (!TryBuildWebSocketUri(serverUrl, out var url))
        {
            Debug.LogError($"[ClientCore] 잘못된 서버 URL: '{serverUrl}'");
            return;
        }

        _cts = new CancellationTokenSource();
        var token = _cts.Token;
        var retryDelay = reconnectInterval;

        // 스레드풀에서 실행해서 메인 스레드(유니티 SynchronizationContext)를 막지 않도록 한다.
        _receiveTask = Task.Run(() => RunAsync(url, retryDelay, token));
    }

    // API 주소처럼 http(s)://호스트/경로 로 입력해도 접속할 수 있도록 ws(s):// 로 변환한다.
    private static bool TryBuildWebSocketUri(string input, out Uri uri)
    {
        uri = null;
        if (string.IsNullOrWhiteSpace(input) || !Uri.TryCreate(input.Trim(), UriKind.Absolute, out var parsed))
        {
            return false;
        }

        var builder = new UriBuilder(parsed);
        switch (parsed.Scheme)
        {
            case "ws":
            case "wss":
                break;
            case "http":
                builder.Scheme = "ws";
                break;
            case "https":
                builder.Scheme = "wss";
                break;
            default:
                return false;
        }

        uri = builder.Uri;
        return true;
    }

    public void Disconnect()
    {
        if (_cts == null)
        {
            return;
        }

        _cts.Cancel();
        _cts.Dispose();
        _cts = null;
        _receiveTask = null;
        _isConnected = false;
    }

    private void Update()
    {
        byte[] frame;
        lock (_frameLock)
        {
            frame = _pendingFrame;
            _pendingFrame = null;
        }

        if (frame != null)
        {
            // LoadImage는 JPEG 크기에 맞춰 텍스처 크기를 자동으로 바꾼다.
            // markNonReadable=false로 두어 GetPixels 등으로 픽셀 처리가 가능하도록 한다.
            if (FrameTexture.LoadImage(frame, false))
            {
                LastFrameBytes = frame.Length;
                _framesSinceLastFpsUpdate++;

                if (targetImage != null)
                {
                    if (targetImage.texture != FrameTexture)
                    {
                        targetImage.texture = FrameTexture;
                    }

                    // 영상 비율을 유지한 채 화면에 맞추기 (RawImage에 AspectRatioFitter가 있을 때만)
                    if (_aspectFitter != null)
                    {
                        _aspectFitter.aspectRatio = (float)FrameTexture.width / FrameTexture.height;
                    }
                }

                FrameReceived?.Invoke(FrameTexture);
            }
        }

        _fpsTimer += Time.unscaledDeltaTime;
        if (_fpsTimer >= 1f)
        {
            ReceiveFps = _framesSinceLastFpsUpdate / _fpsTimer;
            _framesSinceLastFpsUpdate = 0;
            _fpsTimer = 0f;
        }
    }

    // 접속 → 수신 → (끊기면) 대기 후 재접속을 반복한다.
    private async Task RunAsync(Uri url, float retryDelay, CancellationToken token)
    {
        while (!token.IsCancellationRequested)
        {
            using (var socket = new ClientWebSocket())
            {
                try
                {
                    Debug.Log($"[ClientCore] 서버 접속 시도: {url}");
                    await socket.ConnectAsync(url, token).ConfigureAwait(false);
                    _isConnected = true;
                    Debug.Log("[ClientCore] 서버 접속 성공");

                    await ReceiveLoopAsync(socket, token).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    // Disconnect() 또는 오브젝트 파괴로 인한 정상 종료
                }
                catch (Exception e)
                {
                    Debug.LogWarning($"[ClientCore] 연결 오류: {e.Message}");
                }
                finally
                {
                    _isConnected = false;
                    await CloseQuietlyAsync(socket).ConfigureAwait(false);
                }
            }

            if (token.IsCancellationRequested || retryDelay <= 0f)
            {
                break;
            }

            try
            {
                await Task.Delay(TimeSpan.FromSeconds(retryDelay), token).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                break;
            }
        }
    }

    private async Task ReceiveLoopAsync(ClientWebSocket socket, CancellationToken token)
    {
        var chunk = new byte[ReceiveChunkSize];
        var message = new MemoryStream();

        while (!token.IsCancellationRequested && socket.State == WebSocketState.Open)
        {
            // 한 프레임(JPEG)이 여러 조각으로 나뉘어 올 수 있으므로 EndOfMessage까지 모은다.
            message.SetLength(0);
            WebSocketReceiveResult result;

            do
            {
                result = await socket.ReceiveAsync(new ArraySegment<byte>(chunk), token).ConfigureAwait(false);

                if (result.MessageType == WebSocketMessageType.Close)
                {
                    Debug.Log($"[ClientCore] 서버가 연결을 종료했습니다: {result.CloseStatus} {result.CloseStatusDescription}");
                    return;
                }

                message.Write(chunk, 0, result.Count);

                if (message.Length > MaxFrameBytes)
                {
                    throw new InvalidDataException($"프레임 크기가 상한({MaxFrameBytes} bytes)을 초과했습니다.");
                }
            }
            while (!result.EndOfMessage);

            if (result.MessageType != WebSocketMessageType.Binary || message.Length == 0)
            {
                continue;
            }

            // 아직 메인 스레드가 가져가지 않은 프레임이 있으면 덮어쓴다(최신 프레임 우선).
            var frame = message.ToArray();
            lock (_frameLock)
            {
                _pendingFrame = frame;
            }
        }
    }

    private static async Task CloseQuietlyAsync(ClientWebSocket socket)
    {
        if (socket.State != WebSocketState.Open && socket.State != WebSocketState.CloseReceived)
        {
            return;
        }

        try
        {
            using (var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(1)))
            {
                await socket.CloseAsync(WebSocketCloseStatus.NormalClosure, "client closing", timeout.Token).ConfigureAwait(false);
            }
        }
        catch
        {
            // 종료 중 오류는 무시
        }
    }

    private void OnDestroy()
    {
        Disconnect();

        if (FrameTexture != null)
        {
            Destroy(FrameTexture);
            FrameTexture = null;
        }
    }
}
