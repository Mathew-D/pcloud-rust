use gtk::prelude::*;
use gtk::{
    Application, ApplicationWindow, Box as GtkBox, Button, ComboBoxText, Entry, Label, Orientation,
    Switch,
};
use pcloudrs::config::PCloudConfig;

const LOG_LEVELS: [&str; 6] = ["NONE", "ERROR", "WARNING", "INFO", "NOTICE", "DEBUG"];

fn row(title: &str, description: &str, control: &impl IsA<gtk::Widget>) -> GtkBox {
    let row = GtkBox::new(Orientation::Horizontal, 18);
    let text = GtkBox::new(Orientation::Vertical, 3);
    text.set_hexpand(true);
    let title = Label::new(Some(title));
    title.set_xalign(0.0);
    let description = Label::new(Some(description));
    description.set_xalign(0.0);
    description.set_wrap(true);
    description.add_css_class("dim-label");
    text.append(&title);
    text.append(&description);
    row.append(&text);
    control.set_valign(gtk::Align::Center);
    row.append(control);
    row
}

fn section(title: &str) -> (GtkBox, GtkBox) {
    let section = GtkBox::new(Orientation::Vertical, 10);
    let heading = Label::new(Some(title));
    heading.set_xalign(0.0);
    heading.add_css_class("heading");
    section.append(&heading);
    let content = GtkBox::new(Orientation::Vertical, 14);
    content.set_margin_start(4);
    section.append(&content);
    (section, content)
}

fn build_window(app: &Application) {
    let window = ApplicationWindow::builder()
        .application(app)
        .title("pcloudrs Settings")
        .default_width(620)
        .default_height(610)
        .build();

    let (config, load_error) = match PCloudConfig::try_load() {
        Ok(config) => (config, None),
        Err(error) => (PCloudConfig::default(), Some(format!("{error:#}"))),
    };

    let root = GtkBox::new(Orientation::Vertical, 0);
    let header = gtk::HeaderBar::new();
    let cancel = Button::with_label("Cancel");
    let save = Button::with_label("Save");
    save.add_css_class("suggested-action");
    header.pack_start(&cancel);
    header.pack_end(&save);
    window.set_titlebar(Some(&header));

    let scroll = gtk::ScrolledWindow::builder()
        .hscrollbar_policy(gtk::PolicyType::Never)
        .vexpand(true)
        .build();
    let content = GtkBox::new(Orientation::Vertical, 24);
    content.set_margin_top(24);
    content.set_margin_bottom(24);
    content.set_margin_start(24);
    content.set_margin_end(24);
    let intro = Label::new(Some(
        "Changes take effect the next time the daemon starts. Sign-in is managed from the tray.",
    ));
    intro.set_xalign(0.0);
    intro.set_wrap(true);
    intro.add_css_class("dim-label");
    content.append(&intro);

    let error = Label::new(load_error.as_deref());
    error.set_xalign(0.0);
    error.set_wrap(true);
    error.add_css_class("error");
    error.set_visible(load_error.is_some());
    save.set_sensitive(load_error.is_none());
    content.append(&error);

    let mount = Entry::builder()
        .text(&config.mount_point)
        .placeholder_text("~/pCloudDrive")
        .width_chars(24)
        .build();
    let cache = Entry::builder()
        .text(config.cache_size_gb.to_string())
        .width_chars(8)
        .input_purpose(gtk::InputPurpose::Digits)
        .build();
    let transfers = Entry::builder()
        .text(config.max_inflight.to_string())
        .width_chars(8)
        .input_purpose(gtk::InputPurpose::Digits)
        .build();
    let (storage, storage_content) = section("Storage");
    storage_content.append(&row(
        "Mount point",
        "Leave empty to use the default.",
        &mount,
    ));
    storage_content.append(&row(
        "Cache size (GB)",
        "Set to 0 to use the daemon default.",
        &cache,
    ));
    storage_content.append(&row(
        "Parallel transfers",
        "Maximum simultaneous downloads and uploads (1 or more).",
        &transfers,
    ));
    content.append(&storage);

    let log_level = ComboBoxText::new();
    for level in LOG_LEVELS {
        log_level.append(Some(level), level);
    }
    if !log_level.set_active_id(Some(&config.log_level)) {
        log_level.append(Some(&config.log_level), &config.log_level);
        log_level.set_active_id(Some(&config.log_level));
    }
    let log_path = Entry::builder()
        .text(&config.log_path)
        .placeholder_text("~/.pcloud/debug.log")
        .width_chars(24)
        .build();
    let (logging, logging_content) = section("Logging");
    logging_content.append(&row(
        "Log level",
        "Choose how much detail to record.",
        &log_level,
    ));
    logging_content.append(&row(
        "Log path",
        "Leave empty to use the default.",
        &log_path,
    ));
    content.append(&logging);

    let save_password = Switch::builder().active(config.save_password).build();
    let trusted_device = Switch::builder().active(config.trusted_device).build();
    let (account, account_content) = section("Account");
    account_content.append(&row(
        "Save password",
        "Store passwords on future sign-ins. Turning this off does not remove a previously saved password.",
        &save_password,
    ));
    account_content.append(&row(
        "Trust this device",
        "Remember this device for two-factor authentication.",
        &trusted_device,
    ));
    content.append(&account);
    scroll.set_child(Some(&content));
    root.append(&scroll);
    window.set_child(Some(&root));

    let close_window = window.clone();
    cancel.connect_clicked(move |_| close_window.close());
    let save_window = window.clone();
    save.connect_clicked(move |_| {
        let cache_size_gb = match cache.text().parse::<u64>() {
            Ok(value) => value,
            Err(_) => {
                error.set_text("Cache size must be a whole number of GB (0 or greater).");
                error.set_visible(true);
                return;
            }
        };
        let max_inflight = match transfers.text().parse::<u64>() {
            Ok(value) if value >= 1 => value,
            _ => {
                error.set_text("Parallel transfers must be a whole number of 1 or more.");
                error.set_visible(true);
                return;
            }
        };
        let Some(level) = log_level.active_id() else {
            error.set_text("Choose a log level.");
            error.set_visible(true);
            return;
        };
        let updated = PCloudConfig {
            mount_point: mount.text().to_string(),
            cache_size_gb,
            max_inflight,
            log_level: level.to_string(),
            log_path: log_path.text().to_string(),
            save_password: save_password.is_active(),
            trusted_device: trusted_device.is_active(),
        };
        match updated.save() {
            Ok(()) => save_window.close(),
            Err(err) => {
                error.set_text(&format!("{err:#}"));
                error.set_visible(true);
            }
        }
    });
    window.present();
}

fn main() -> gtk::glib::ExitCode {
    gtk::gdk::set_allowed_backends("wayland");
    let app = Application::builder()
        .application_id("io.github.mathew_d.pcloudrs.settings")
        .build();
    app.connect_activate(|app| {
        if let Some(window) = app.active_window() {
            window.present();
        } else {
            build_window(app);
        }
    });
    app.run()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn descendants(widget: &gtk::Widget) -> Vec<gtk::Widget> {
        let mut result = vec![widget.clone()];
        let mut child = widget.first_child();
        while let Some(current) = child {
            result.extend(descendants(&current));
            child = current.next_sibling();
        }
        result
    }

    fn button(window: &ApplicationWindow, name: &str) -> Button {
        descendants(&window.titlebar().unwrap())
            .into_iter()
            .filter_map(|widget| widget.downcast::<Button>().ok())
            .find(|button| button.label().as_deref() == Some(name))
            .unwrap()
    }

    #[test]
    #[ignore = "requires a Wayland display"]
    fn settings_save_cancel_and_validation() {
        let dir = std::env::temp_dir().join(format!("pcloudrs-gui-test-{}", std::process::id()));
        std::fs::create_dir(&dir).unwrap();
        std::env::set_var("XDG_CONFIG_HOME", &dir);
        gtk::gdk::set_allowed_backends("wayland");
        gtk::init().unwrap();
        let app = Application::builder()
            .application_id("io.github.mathew_d.pcloudrs.settings.test")
            .build();
        app.register(None::<&gtk::gio::Cancellable>).unwrap();

        build_window(&app);
        let window = app
            .active_window()
            .unwrap()
            .downcast::<ApplicationWindow>()
            .unwrap();
        let entries: Vec<Entry> = descendants(&window.clone().upcast())
            .into_iter()
            .filter_map(|widget| widget.downcast::<Entry>().ok())
            .collect();
        entries[0].set_text("/tmp/mount");
        entries[1].set_text("invalid");
        button(&window, "Save").emit_clicked();
        assert!(window.is_visible());
        assert!(!dir.join("pcloudrs/config.json").exists());
        button(&window, "Cancel").emit_clicked();
        assert!(!dir.join("pcloudrs/config.json").exists());

        build_window(&app);
        let window = app
            .active_window()
            .unwrap()
            .downcast::<ApplicationWindow>()
            .unwrap();
        let entries: Vec<Entry> = descendants(&window.clone().upcast())
            .into_iter()
            .filter_map(|widget| widget.downcast::<Entry>().ok())
            .collect();
        entries[0].set_text("/tmp/mount");
        entries[1].set_text("8");
        button(&window, "Save").emit_clicked();
        let saved = PCloudConfig::try_load().unwrap();
        assert_eq!(saved.mount_point, "/tmp/mount");
        assert_eq!(saved.cache_size_gb, 8);

        let path = dir.join("pcloudrs/config.json");
        std::fs::write(&path, "invalid json").unwrap();
        build_window(&app);
        let window = app
            .active_window()
            .unwrap()
            .downcast::<ApplicationWindow>()
            .unwrap();
        assert!(!button(&window, "Save").is_sensitive());
        window.close();
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "invalid json");
        std::fs::remove_file(path).unwrap();
        std::fs::remove_dir(dir.join("pcloudrs")).unwrap();
        std::fs::remove_dir(dir).unwrap();
    }
}
