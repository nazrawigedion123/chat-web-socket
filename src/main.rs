use std::{
    collections::HashSet,
    fmt::format,
    io::{self, Write},
    ops::ControlFlow::Continue,
    sync::{Arc, Mutex},
};

use futures::{SinkExt, StreamExt};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::broadcast,
    sync::broadcast::Sender,
};
use tokio_util::codec::{FramedRead, FramedWrite, LinesCodec};

const HELP_MSG: &str = include_str!("help.txt");
pub static ADJECTIVES: [&str; 6] = [
    "Mushy", "Starry", "Peaceful", "Phony", "Amazing", "Queasy",
    // ...
];

#[derive(Clone)]
struct Names(Arc<Mutex<HashSet<String>>>);
impl Names {
    fn new() -> Self {
        Self(Arc::new(Mutex::new(HashSet::new())))
    }

    fn insert(&self, name: String) -> bool {
        let mut set = self.0.lock().unwrap();
        set.insert(name)
    }
    fn get_unique(&self) -> String {
        let mut name = random_name();
        let mut guard = self.0.lock().unwrap();
        while !guard.insert(name.clone()) {
            name = random_name()
        }
        name
    }

    fn remove(&self, name: &str) -> bool {
        let mut set = self.0.lock().unwrap();
        set.remove(name)
    }
}

pub static ANIMALS: [&str; 6] = [
    "Owl", "Mantis", "Gopher", "Robin", "Vulture", "Prawn",
    // ...
];
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let server = TcpListener::bind("127.0.0.1:42069").await?;
    let (tx, _) = broadcast::channel::<String>(32);
    let names = Names::new();

    loop {
        let (mut tcp, _) = server.accept().await?;
        tokio::spawn(handle_user(tcp, tx.clone(), names.clone()));
    }
}

// async fn handle_user(mut tcp: TcpStream, tx: Sender<String>) -> anyhow::Result<()> {
//     let (reader, writer) = tcp.split();
//     let mut stream = FramedRead::new(reader, LinesCodec::new());
//     let mut sink = FramedWrite::new(writer, LinesCodec::new());
//     // let mut line = String::from_utf8(buffer[..n].to_vec())?;

//     let mut rx = tx.subscribe();

//     // // line.pop();
//     // // line.pop();
//     // line.push_str(" ❤️\n");
//     // let _ = tcp.write(line.as_bytes()).await?;
//     sink.send(HELP_MSG).await?;
//     loop {
//         tokio::select! {
//             Some(result) =stream.next()=>{
//                 match result{
//                     Ok(user_msg)=>{
//                          if user_msg.starts_with("/help") {
//             sink.send(HELP_MSG).await?;
//         } else if user_msg.starts_with("/quit") {
//             break;
//         } else {
//             user_msg.push_str(" ❤️\n");
//             sink.send(user_msg).await?;
//             let peer_msg = rx.recv().await?;
//             sink.send(peer_msg).await?;
//         }

//                     }

//                 }
//                 Err(_) => break,

//             }
//             msg_result = rx.recv() => {
//                 match msg_result {
//                     Ok(peer_msg) => {
//                         // Send the broadcasted message out to this user's terminal
//                         sink.send(peer_msg).await?;
//                     }
//                     Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
//                         // User fell behind, ignore or handle lag
//                     }
//                     Err(_) => break, // Channel closed
//                 }
//             }

//         }
//     }
//     // while let Some(Ok(mut user_msg)) = stream.next().await {
//     //     if user_msg.starts_with("/help") {
//     //         sink.send(HELP_MSG).await?;
//     //     } else if user_msg.starts_with("/quit") {
//     //         break;
//     //     } else {
//     //         user_msg.push_str(" ❤️\n");
//     //         sink.send(user_msg).await?;
//     //         let peer_msg = rx.recv().await?;
//     //         sink.send(peer_msg).await?;
//     //     }
//     // }
//     Ok(())
// }
async fn handle_user(mut tcp: TcpStream, tx: Sender<String>, names: Names) -> anyhow::Result<()> {
    let (reader, writer) = tcp.split();
    let mut stream = FramedRead::new(reader, LinesCodec::new());
    let mut sink = FramedWrite::new(writer, LinesCodec::new());

    let mut name = names.get_unique();

    let mut rx = tx.subscribe();

    // Send the welcome message right away
    let _ = sink.send(HELP_MSG).await;

    loop {
        sink.send(format!("what is your name")).await?;
        let name_sub = stream.next().await.unwrap();
        if let Ok(s) = name_sub {
            let changed_name = names.insert(s.clone());

            if changed_name {
                name = s;
                break;
            } else {
                // tell user that name is
                // already taken
                sink.send(format!("{s} is already taken")).await?;
            }
        }
        // Errors are ignored (no action needed)
    }
    sink.send(format!("your name is {name}")).await;

    loop {
        tokio::select! {

            // Option 1: We receive a message from THIS user's terminal
            Some(result) = stream.next() => {
                match result {
                    Ok(user_msg) => {
                        if user_msg.starts_with("/name"){
                            let new_name=user_msg.split_ascii_whitespace().nth(1).unwrap().to_owned();
                            let changed_name=names.insert(new_name.clone());
                            if changed_name{
                                tx.send(format!("{name}  is now {new_name}"))?;
                                names.remove(&name);
                                name=new_name;
                            }else{
                                sink.send(
                    format!("{new_name} is already taken")
                ).await?;
                            }

                        }  else if user_msg.starts_with("/help") {
                            let _ = sink.send(HELP_MSG).await;
                        } else if user_msg.starts_with("/quit") {
                            break;
                        } else {
                            // Format the message and BROADCAST it to everyone
                            let formatted_msg = format!("{}:{} ❤️",name, user_msg);
                            // // If nobody else is connected, sending might return an error, so we ignore it
                             let _ = tx.send(formatted_msg);
                            // ()
                        }
                    }
                    Err(_) => break, // Client disconnected or error occurred
                }
            }

            // Option 2: Someone else broadcasted a message to the channel
            msg_result = rx.recv() => {
                match msg_result {
                    Ok(peer_msg) => {
                        // Send the broadcasted message out to this user's terminal
                        sink.send(peer_msg).await?;
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                        // User fell behind, ignore or handle lag
                    }
                    Err(_) => break, // Channel closed
                }
            }
        }
    }

    Ok(())
}

pub fn random_name() -> String {
    let adjective = fastrand::choice(ADJECTIVES).unwrap();
    let animal = fastrand::choice(ANIMALS).unwrap();
    format!("{adjective}{animal}")
}

async fn get_name() -> String {
    let name = input("What is your name");
    name
}

pub fn input(prompt: &str) -> String {
    loop {
        print!("{prompt}");
        io::stdout().flush().unwrap();
        let mut input = String::new();

        io::stdin().read_line(&mut input).unwrap();

        input = input.trim().to_string();
        if !input.is_empty() {
            return input;
        }
        print!("input cant be empty")
    }
}
