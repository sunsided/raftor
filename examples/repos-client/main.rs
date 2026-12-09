//! A terminal UI for `repos-server`: type or pick an `owner/name` and see what GitHub says
//! about it, as the server's `Repo` grain caches it. Two names compare them side by side.
//!
//! Run with `cargo run -p repos-client -- [gateway]` while the server runs; the gateway
//! defaults to `127.0.0.1:7879`. Enter looks up, F5 refreshes from GitHub, Up and Down
//! pick a recent name, Esc quits.
//!
//! The client knows the grains only by their interfaces, `repos-api`, and registers nothing
//! with its [`Client`].

use std::error::Error;
use std::time::SystemTime;

use raftor::CallError;
use raftor::Client;
use raftor::security::ClientSecurity;
use ratatui::DefaultTerminal;
use ratatui::Frame;
use ratatui::crossterm::event;
use ratatui::crossterm::event::Event;
use ratatui::crossterm::event::KeyCode;
use ratatui::crossterm::event::KeyEventKind;
use ratatui::layout::Constraint;
use ratatui::layout::Layout;
use ratatui::layout::Rect;
use ratatui::style::Stylize;
use ratatui::text::Line;
use ratatui::widgets::Block;
use ratatui::widgets::List;
use ratatui::widgets::ListState;
use ratatui::widgets::Paragraph;
use ratatui::widgets::Wrap;
use repos_api::CompareRef;
use repos_api::Comparison;
use repos_api::RepoError;
use repos_api::RepoInfo;
use repos_api::RepoRef;

/// Names to start with, so there is something to pick.
const SUGGESTIONS: [&str; 4] = [
    "sunsided/raftor",
    "tokio-rs/tokio",
    "ratatui/ratatui",
    "rust-lang/rust",
];

/// What the main pane shows.
enum View {
    /// Nothing asked yet.
    Help,
    /// The call is under way.
    Loading,
    /// One repository.
    Repo(Box<RepoInfo>),
    /// Two repositories.
    Comparison(Box<Comparison>),
    /// The call failed.
    Failed(String),
}

/// The UI's state.
struct App {
    /// The client of the server's gateway.
    client: Client,
    /// What the user typed.
    input: String,
    /// Recent names, newest first.
    recent: Vec<String>,
    /// The picked entry of `recent`.
    picked: ListState,
    /// The main pane.
    view: View,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let gateway = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "127.0.0.1:7879".to_owned());
    // The server runs `insecure_dev`; under `tls`, load the client's certificate instead.
    let client = Client::builder(vec![gateway], ClientSecurity::Plain).build();
    let mut app = App {
        client,
        input: String::new(),
        recent: SUGGESTIONS.map(str::to_owned).to_vec(),
        picked: ListState::default(),
        view: View::Help,
    };

    let mut terminal = ratatui::init();
    let result = app.run(&mut terminal).await;
    ratatui::restore();

    result
}

impl App {
    /// Draw and handle keys until the user quits.
    async fn run(&mut self, terminal: &mut DefaultTerminal) -> Result<(), Box<dyn Error>> {
        loop {
            terminal.draw(|frame| self.draw(frame))?;
            let Event::Key(key) = event::read()? else {
                continue;
            };
            if key.kind != KeyEventKind::Press {
                continue;
            }

            match key.code {
                KeyCode::Esc => return Ok(()),
                KeyCode::Char(c) => self.input.push(c),
                KeyCode::Backspace => {
                    self.input.pop();
                }
                KeyCode::Up => self.pick(-1),
                KeyCode::Down => self.pick(1),
                KeyCode::Enter | KeyCode::F(5) => {
                    self.view = View::Loading;
                    terminal.draw(|frame| self.draw(frame))?;
                    self.view = self.call(key.code == KeyCode::F(5)).await;
                }
                _ => {}
            }
        }
    }

    /// Move the pick by `step` and copy the picked name into the input.
    fn pick(&mut self, step: isize) {
        let last = self.recent.len().saturating_sub(1);
        let index = self
            .picked
            .selected()
            .map_or(0, |index| index.saturating_add_signed(step).min(last));
        if let Some(name) = self.recent.get(index) {
            self.picked.select(Some(index));
            self.input.clone_from(name);
        }
    }

    /// Ask the server about the names in the input: one is looked up (fetched anew if
    /// `refresh`), two are compared.
    async fn call(&mut self, refresh: bool) -> View {
        let names: Vec<String> = self.input.split_whitespace().map(str::to_owned).collect();
        let view = match names.as_slice() {
            [name] if refresh => shown(self.client.get::<RepoRef>(name.as_str()).refresh().await),
            [name] => shown(self.client.get::<RepoRef>(name.as_str()).info().await),
            [left, right] => match self
                .client
                .get::<CompareRef>("tui")
                .compare(left.clone(), right.clone())
                .await
            {
                Ok(comparison) => View::Comparison(Box::new(comparison)),
                Err(error) => View::Failed(error.to_string()),
            },
            _ => View::Failed("type owner/name, or two of them to compare".to_owned()),
        };

        if !matches!(view, View::Failed(_)) {
            self.remember(names);
        }
        view
    }

    /// Put `names` first among the recent names.
    fn remember(&mut self, names: Vec<String>) {
        for name in names.into_iter().rev() {
            self.recent.retain(|recent| *recent != name);
            self.recent.insert(0, name);
        }
        self.picked.select(None);
    }

    /// The whole screen: input, recent names, the main pane and the keys.
    fn draw(&mut self, frame: &mut Frame<'_>) {
        let [input, body, keys] = Layout::vertical([
            Constraint::Length(3),
            Constraint::Min(0),
            Constraint::Length(1),
        ])
        .areas(frame.area());
        let [recent, main] =
            Layout::horizontal([Constraint::Length(28), Constraint::Min(0)]).areas(body);

        let prompt = Paragraph::new(format!("{}_", self.input))
            .block(Block::bordered().title(" owner/name, or two to compare "));
        frame.render_widget(prompt, input);
        let list = List::new(self.recent.iter().map(String::as_str))
            .block(Block::bordered().title(" recent "))
            .highlight_symbol("> ");
        frame.render_stateful_widget(list, recent, &mut self.picked);
        self.draw_view(frame, main);
        let help = " Enter look up · F5 refresh from GitHub · ↑↓ pick · Esc quit";
        frame.render_widget(Line::from(help).dim(), keys);
    }

    /// The main pane, in `area`.
    fn draw_view(&self, frame: &mut Frame<'_>, area: Rect) {
        let text = |lines: Vec<Line<'static>>, title: &str| {
            Paragraph::new(lines)
                .wrap(Wrap { trim: true })
                .block(Block::bordered().title(format!(" {title} ")))
        };

        match &self.view {
            View::Help => frame.render_widget(text(vec![help()], "repos"), area),
            View::Loading => frame.render_widget(text(vec!["asking…".into()], "repos"), area),
            View::Failed(error) => {
                frame.render_widget(text(vec![error.clone().red().into()], "error"), area);
            }
            View::Repo(info) => frame.render_widget(text(lines(info), &info.name), area),
            View::Comparison(comparison) => {
                let Comparison { left, right } = &**comparison;
                let [l, r] = Layout::horizontal([Constraint::Fill(1); 2]).areas(area);
                frame.render_widget(text(lines(left), &left.name), l);
                frame.render_widget(text(lines(right), &right.name), r);
            }
        }
    }
}

/// The view of a repository call's result.
fn shown(result: Result<RepoInfo, CallError<RepoError>>) -> View {
    match result {
        Ok(info) => View::Repo(Box::new(info)),
        Err(error) => View::Failed(error.to_string()),
    }
}

/// What the main pane says before the first call.
fn help() -> Line<'static> {
    "Type owner/name and press Enter, or pick a recent name with ↑↓.".into()
}

/// `info`, a fact per line.
fn lines(info: &RepoInfo) -> Vec<Line<'static>> {
    let or_none = |value: &Option<String>| value.clone().unwrap_or_else(|| "-".to_owned());
    let mut lines = vec![
        Line::from(or_none(&info.description)).italic(),
        Line::default(),
        format!(
            "★ {}   forks {}   open issues {}",
            info.stars, info.forks, info.open_issues
        )
        .bold()
        .into(),
        format!("language   {}", or_none(&info.language)).into(),
        format!("license    {}", or_none(&info.license)).into(),
        format!("branch     {}", info.default_branch).into(),
        format!("pushed     {}", info.pushed_at).into(),
        format!("topics     {}", info.topics.join(", ")).into(),
        Line::from(info.html_url.clone()).underlined(),
        Line::default(),
        format!("fetched from GitHub {}", age(info.fetched_at))
            .dim()
            .into(),
    ];
    if info.archived {
        lines.insert(1, Line::from("archived").yellow());
    }

    lines
}

/// How long ago `fetched_at`, in seconds since the Unix epoch, was.
fn age(fetched_at: u64) -> String {
    let now = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_secs());

    match now.saturating_sub(fetched_at) {
        0..60 => "just now".to_owned(),
        seconds @ 60..3600 => format!("{} min ago", seconds / 60),
        seconds => format!("{} h ago", seconds / 3600),
    }
}
