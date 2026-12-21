use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

pub(super) fn response(status: u16, body: &[u8]) -> Vec<u8> {
  [format!("HTTP/1.1 {status} mock\r\nX-Reason: testing\r\nConnection: close\r\nContent-Length: {}\r\n\r\n",body.len()).into_bytes(),body.to_vec()].concat()
}

pub(super) async fn server(responses: Vec<Vec<u8>>) -> (String, JoinHandle<Vec<String>>) {
  let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let provider = format!("http://{}", listener.local_addr().unwrap());
  let task = tokio::spawn(async move {
    let mut requests = Vec::new();
    for reply in responses {
      let (mut stream, _) = listener.accept().await.unwrap();
      let mut data = Vec::new();
      loop {
        let mut buf = [0; 32];
        let count = stream.read(&mut buf).await.unwrap();
        assert_ne!(count, 0);
        data.extend_from_slice(&buf[..count]);
        if let Some((head, body)) = String::from_utf8_lossy(&data).split_once("\r\n\r\n") {
          let expected: usize = head
            .lines()
            .find_map(|s| s.strip_prefix("content-length: "))
            .unwrap_or("0")
            .parse()
            .unwrap();
          if body.len() >= expected {
            break;
          }
        }
      }
      requests.push(String::from_utf8(data).unwrap());
      stream.write_all(&reply).await.unwrap();
    }
    requests
  });
  (provider, task)
}
