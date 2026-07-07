use {
    super::errors::ClientError,
    crate::session::client_session::{ClientSession, ClientSessionType},
    bytesio::bytesio::TlsIO,
    std::{
        collections::HashMap,
        sync::{
            atomic::{AtomicBool, Ordering},
            Arc,
        },
        time::Duration,
    },
    streamhub::{
        define::{BroadcastEvent, BroadcastEventReceiver, StreamHubEventSender},
        stream::StreamIdentifier,
    },
    tokio::net::TcpStream,
};

pub struct PushClient {
    address: String,
    //if configured, override the app/stream name of the relayed stream
    //(needed when pushing to platforms like Twitch/YouTube that expect
    //their own app name and stream key)
    app_name: Option<String>,
    stream_name: Option<String>,
    //use rtmps (TLS) when connecting, required by e.g. Facebook Live
    tls: bool,
    client_event_consumer: BroadcastEventReceiver,
    channel_event_producer: StreamHubEventSender,
    //one supervised push per locally published stream; the flag is cleared
    //on UnPublish so the supervisor stops reconnecting
    active_streams: HashMap<String, Arc<AtomicBool>>,
}

impl PushClient {
    pub fn new(
        address: String,
        app_name: Option<String>,
        stream_name: Option<String>,
        tls: bool,
        consumer: BroadcastEventReceiver,
        producer: StreamHubEventSender,
    ) -> Self {
        Self {
            address,
            app_name,
            stream_name,
            tls,
            client_event_consumer: consumer,
            channel_event_producer: producer,
            active_streams: HashMap::new(),
        }
    }

    pub async fn run(&mut self) -> Result<(), ClientError> {
        log::info!("push client run...");

        loop {
            let val = self.client_event_consumer.recv().await?;

            match val {
                BroadcastEvent::Publish { identifier } => {
                    if let StreamIdentifier::Rtmp {
                        app_name,
                        stream_name,
                    } = identifier
                    {
                        let key = format!("{app_name}/{stream_name}");
                        if let Some(active) = self.active_streams.get(&key) {
                            if active.load(Ordering::Relaxed) {
                                log::info!("push to {} already running for {}", self.address, key);
                                continue;
                            }
                        }
                        log::info!(
                            "publish app_name: {} stream_name: {} address: {}",
                            app_name.clone(),
                            stream_name.clone(),
                            self.address.clone()
                        );

                        let active = Arc::new(AtomicBool::new(true));
                        self.active_streams.insert(key, active.clone());

                        let push_app_name =
                            self.app_name.clone().unwrap_or_else(|| app_name.clone());
                        let push_stream_name = self
                            .stream_name
                            .clone()
                            .unwrap_or_else(|| stream_name.clone());

                        tokio::spawn(Self::supervise_push(
                            self.address.clone(),
                            self.tls,
                            push_app_name,
                            push_stream_name,
                            app_name,
                            stream_name,
                            self.channel_event_producer.clone(),
                            active,
                        ));
                    }
                }

                BroadcastEvent::UnPublish { identifier } => {
                    if let StreamIdentifier::Rtmp {
                        app_name,
                        stream_name,
                    } = identifier
                    {
                        let key = format!("{app_name}/{stream_name}");
                        if let Some(active) = self.active_streams.remove(&key) {
                            active.store(false, Ordering::Relaxed);
                            log::info!("push to {} stopping: {} unpublished", self.address, key);
                        }
                    }
                }

                _ => {
                    log::trace!("push client receive other events");
                }
            }
        }
    }

    //keep one push session alive for the given stream as long as it stays
    //published locally, reconnecting with backoff on any disconnect
    #[allow(clippy::too_many_arguments)]
    async fn supervise_push(
        address: String,
        tls: bool,
        push_app_name: String,
        push_stream_name: String,
        sub_app_name: String,
        sub_stream_name: String,
        producer: StreamHubEventSender,
        active: Arc<AtomicBool>,
    ) {
        let mut retry_delay = 2u64;

        while active.load(Ordering::Relaxed) {
            let started = tokio::time::Instant::now();
            let result = Self::run_push_session(
                &address,
                tls,
                push_app_name.clone(),
                push_stream_name.clone(),
                sub_app_name.clone(),
                sub_stream_name.clone(),
                producer.clone(),
            )
            .await;

            if !active.load(Ordering::Relaxed) {
                break;
            }
            if let Err(err) = result {
                log::error!("push session to {} error: {}", address, err);
            }
            //a session that survived a while resets the backoff
            if started.elapsed() > Duration::from_secs(60) {
                retry_delay = 2;
            }
            log::warn!(
                "push to {} disconnected, reconnecting in {}s",
                address,
                retry_delay
            );
            tokio::time::sleep(Duration::from_secs(retry_delay)).await;
            retry_delay = (retry_delay * 2).min(30);
        }
        log::info!("push supervisor for {} ended", address);
    }

    async fn run_push_session(
        address: &str,
        tls: bool,
        push_app_name: String,
        push_stream_name: String,
        sub_app_name: String,
        sub_stream_name: String,
        producer: StreamHubEventSender,
    ) -> Result<(), ClientError> {
        let stream = TcpStream::connect(address).await?;

        let mut client_session = if tls {
            let remote_addr = stream.peer_addr().ok();
            let domain = address.split(':').next().unwrap_or_default().to_string();
            let tls_io = TlsIO::connect(&domain, stream)
                .await
                .map_err(|err| std::io::Error::new(std::io::ErrorKind::Other, err.to_string()))?;
            ClientSession::new_with_io(
                Box::new(tls_io),
                remote_addr,
                true,
                ClientSessionType::Push,
                address.to_string(),
                push_app_name,
                push_stream_name,
                producer,
                0,
            )
        } else {
            ClientSession::new(
                stream,
                ClientSessionType::Push,
                address.to_string(),
                push_app_name,
                push_stream_name,
                producer,
                0,
            )
        };
        client_session.subscribe(sub_app_name, sub_stream_name);

        client_session
            .run()
            .await
            .map_err(|err| std::io::Error::new(std::io::ErrorKind::Other, err.to_string()))?;

        Ok(())
    }
}
