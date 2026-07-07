use {
    super::errors::ClientError,
    crate::session::client_session::{ClientSession, ClientSessionType},
    bytesio::bytesio::TlsIO,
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
                        log::info!(
                            "publish app_name: {} stream_name: {} address: {}",
                            app_name.clone(),
                            stream_name.clone(),
                            self.address.clone()
                        );
                        //a failed connect to one push target must not kill this
                        //push client, only skip this publish event
                        if let Err(err) = self.push_stream(app_name, stream_name).await {
                            log::error!("push client connect to {} error: {}", self.address, err);
                        }
                    }
                }

                _ => {
                    log::info!("push client receive other events");
                }
            }
        }
    }

    async fn push_stream(&self, app_name: String, stream_name: String) -> Result<(), ClientError> {
        //publish to the remote server under the configured override names (if
        //any), but keep subscribing from the local stream hub under the
        //original names the stream was published with
        let push_app_name = self.app_name.clone().unwrap_or_else(|| app_name.clone());
        let push_stream_name = self
            .stream_name
            .clone()
            .unwrap_or_else(|| stream_name.clone());

        let stream = TcpStream::connect(self.address.clone()).await?;

        let mut client_session = if self.tls {
            let remote_addr = stream.peer_addr().ok();
            let domain = self
                .address
                .split(':')
                .next()
                .unwrap_or_default()
                .to_string();
            let tls_io = TlsIO::connect(&domain, stream)
                .await
                .map_err(|err| std::io::Error::new(std::io::ErrorKind::Other, err.to_string()))?;
            ClientSession::new_with_io(
                Box::new(tls_io),
                remote_addr,
                true,
                ClientSessionType::Push,
                self.address.clone(),
                push_app_name,
                push_stream_name,
                self.channel_event_producer.clone(),
                0,
            )
        } else {
            ClientSession::new(
                stream,
                ClientSessionType::Push,
                self.address.clone(),
                push_app_name,
                push_stream_name,
                self.channel_event_producer.clone(),
                0,
            )
        };
        client_session.subscribe(app_name, stream_name);

        tokio::spawn(async move {
            if let Err(err) = client_session.run().await {
                log::error!("client_session as push client run error: {}", err);
            }
        });

        Ok(())
    }
}
