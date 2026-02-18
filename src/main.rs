use crossbeam_channel::{Sender, unbounded};
use std::thread;
use std::collections::HashMap;
use std::time::Duration;

#[derive(Debug)]
struct ChatMessage {
	client_id: usize,
	content: String
}

enum ClientMessage {
	Welcome { id: usize },
	Text(String),
}

enum Event {
	Join { name: String, sender: Sender<ClientMessage>},
	Message(ChatMessage),
	Leave { id: usize },
}

struct Client {
	name: String,
	sender: Sender<ClientMessage>,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
	let (broker_tx, broker_rx) = unbounded::<Event>();

	let broker_handle = thread::spawn(move || {
		let mut clients: HashMap<usize, Client> = HashMap::new();
		let mut id_counter: usize = 0;

		for event in broker_rx {
			match event {
				Event::Join { name, sender } => {
					let id = id_counter;
					id_counter += 1;

					println!("[Broker] ID {} joined as {}.", id, name);

					sender.send(ClientMessage::Welcome { id }).unwrap();

					clients.insert(id, Client { name, sender });
				},
				Event::Message(message) => {
					if let Some(sender_info) = clients.get(&message.client_id) {
						let formatted_msg = format!("[{}]: {}", sender_info.name, message.content);

						for (client_id, client) in &clients {
							if *client_id != message.client_id {
								let _ = client.sender.send(ClientMessage::Text(formatted_msg.clone()));
							}
						}
					}
				},
				Event::Leave { id } => {
					println!("[Broker] ID {} disconnected.", id);
					clients.remove(&id);
				}
			}
		}
	});

	let spawn_client = |name: String, broker_tx: Sender<Event>| {
		thread::spawn(move || {
			let (client_tx, client_rx) = unbounded::<ClientMessage>();

			broker_tx.send(Event::Join {
				name: name.clone(),
				sender: client_tx,
			}).unwrap();

			let client_id = match client_rx.recv().unwrap() {
				ClientMessage::Welcome { id } => {
					println!("\t -> Client '{}' achnowledged: I am ID {}", name, id);
					id
				},
				_ => panic!("Protocol Error: First message must be Welcome!")
			};

			let rx_printer = client_rx.clone();
      let name_printer = name.clone();
			thread::spawn(move || {
					for msg in rx_printer {
						match msg {
							ClientMessage::Text(text) => {
								println!("\t-> Client '{}' saw: {}", name_printer, text);
							},
							ClientMessage::Welcome { .. } => {}
						}
					}
			});

			thread::sleep(Duration::from_millis(100));
			let message = ChatMessage {
				client_id,
				content: "Hello room!".to_string()
			};
			broker_tx.send(Event::Message(message)).unwrap();

			thread::sleep(Duration::from_millis(500));

			broker_tx.send(Event::Leave { id: client_id }).unwrap();
		})
	};

	let t1 = spawn_client("Yuliya".to_string(), broker_tx.clone());
	let t2 = spawn_client("Brancen".to_string(), broker_tx.clone());
	let t3 = spawn_client("Henry".to_string(), broker_tx.clone());

	drop(broker_tx);

	t1.join().unwrap();
	t2.join().unwrap();
	t3.join().unwrap();

	broker_handle.join().unwrap();

	Ok(())
}
