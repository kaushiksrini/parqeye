pub mod manager;
pub mod metadata;
pub mod row_groups;
pub mod schema;
pub mod visualize;

pub use manager::TabManager;
pub use metadata::MetadataTab;
pub use schema::SchemaTab;
pub use visualize::VisualizeTab;

use crate::app::AppState;
use crate::components::help::HelpSection;
use crossterm::event::KeyEvent;
use std::io;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum EventOutcome {
    Consumed,
    Bubble,
    CopyCell,
    FilterRows(String),
    /// Apply this sort, or clear the sort when None.
    Sort(Option<crate::tabs::visualize::SortSpec>),
    FindCell {
        backwards: bool,
        include_current: bool,
    },
}

pub trait Tab {
    fn on_event(
        &self,
        key_event: KeyEvent,
        state: &mut AppState,
    ) -> Result<EventOutcome, io::Error>;
    /// Commands available in this tab, grouped for the help modal.
    fn help(&self) -> &'static [HelpSection];
    fn to_string(&self) -> String;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crossterm::event::{KeyCode, KeyModifiers};

    fn paging_tabs() -> Vec<Box<dyn Tab>> {
        vec![
            Box::new(MetadataTab::new().with_max_vertical_scroll(11)),
            Box::new(SchemaTab::new().with_max_vertical_scroll(12)),
            Box::new(row_groups::RowGroupsTab::new().with_max_vertical_scroll(12)),
            Box::new(VisualizeTab::new().with_max_rows(12)),
        ]
    }

    #[test]
    fn test_page_keys_move_selection_and_viewport_in_each_tab() {
        for tab in paging_tabs() {
            let mut state = AppState::new();
            state.set_visible_data_rows(5);
            state.right();

            for (key, selected, scroll) in [
                (KeyCode::PageUp, 0, 0),
                (KeyCode::PageDown, 5, 1),
                (KeyCode::PageDown, 10, 6),
                (KeyCode::PageDown, 11, 7),
                (KeyCode::PageDown, 11, 7),
                (KeyCode::PageUp, 6, 6),
                (KeyCode::PageUp, 1, 1),
                (KeyCode::PageUp, 0, 0),
                (KeyCode::PageUp, 0, 0),
            ] {
                tab.on_event(KeyEvent::new(key, KeyModifiers::NONE), &mut state)
                    .unwrap();
                let context = format!("{}: {key:?}", tab.to_string());
                assert_eq!(state.vertical_offset(), selected, "{context}");
                assert_eq!(state.data_vertical_scroll(), scroll, "{context}");
                assert_eq!(state.horizontal_offset(), 1, "{context}");
            }
        }
    }

    #[test]
    fn test_page_keys_use_current_viewport_height_in_each_tab() {
        for tab in paging_tabs() {
            let mut state = AppState::new();
            state.set_visible_data_rows(3);
            tab.on_event(
                KeyEvent::new(KeyCode::PageDown, KeyModifiers::NONE),
                &mut state,
            )
            .unwrap();
            assert_eq!(state.vertical_offset(), 3, "{}", tab.to_string());
            assert_eq!(state.data_vertical_scroll(), 1, "{}", tab.to_string());

            state.set_visible_data_rows(2);
            tab.on_event(
                KeyEvent::new(KeyCode::PageDown, KeyModifiers::NONE),
                &mut state,
            )
            .unwrap();
            assert_eq!(state.vertical_offset(), 5, "{}", tab.to_string());
            assert_eq!(state.data_vertical_scroll(), 4, "{}", tab.to_string());

            tab.on_event(
                KeyEvent::new(KeyCode::PageUp, KeyModifiers::NONE),
                &mut state,
            )
            .unwrap();
            assert_eq!(state.vertical_offset(), 3, "{}", tab.to_string());
            assert_eq!(state.data_vertical_scroll(), 3, "{}", tab.to_string());
        }
    }

    #[test]
    fn test_visualize_page_shortcuts_match_page_keys() {
        let tab = VisualizeTab::new().with_max_rows(12);

        for mode in [
            visualize::SelectionMode::Row,
            visualize::SelectionMode::Column,
            visualize::SelectionMode::Cell,
        ] {
            let mut state = AppState::new();
            state.set_visible_data_rows(5);
            state.visualize_mut().selection_mode = mode;
            let mut page_state = AppState::new();
            page_state.set_visible_data_rows(5);
            page_state.visualize_mut().selection_mode = mode;

            for (shortcut, key) in [
                ('d', KeyCode::PageDown),
                ('d', KeyCode::PageDown),
                ('d', KeyCode::PageDown),
                ('u', KeyCode::PageUp),
                ('u', KeyCode::PageUp),
                ('u', KeyCode::PageUp),
            ] {
                tab.on_event(
                    KeyEvent::new(KeyCode::Char(shortcut), KeyModifiers::CONTROL),
                    &mut state,
                )
                .unwrap();
                tab.on_event(KeyEvent::new(key, KeyModifiers::NONE), &mut page_state)
                    .unwrap();

                assert_eq!(state.vertical_offset(), page_state.vertical_offset());
                assert_eq!(
                    state.data_vertical_scroll(),
                    page_state.data_vertical_scroll()
                );
            }
        }
    }

    #[test]
    fn test_visualize_plain_and_alt_page_letters_leave_navigation_unchanged() {
        let tab = VisualizeTab::new().with_max_rows(12);

        for mode in [
            visualize::SelectionMode::Row,
            visualize::SelectionMode::Column,
            visualize::SelectionMode::Cell,
        ] {
            let mut state = AppState::new();
            state.set_visible_data_rows(3);
            state.jump_to_row(6, 3, 12);
            state.visualize_mut().selection_mode = mode;
            let selected_row = state.vertical_offset();
            let scroll = state.data_vertical_scroll();
            let selection = state.visualize().clone();

            for (letter, modifiers) in [
                ('u', KeyModifiers::NONE),
                ('d', KeyModifiers::NONE),
                ('U', KeyModifiers::SHIFT),
                ('D', KeyModifiers::SHIFT),
                ('u', KeyModifiers::ALT),
                ('d', KeyModifiers::ALT),
                ('u', KeyModifiers::CONTROL | KeyModifiers::ALT),
                ('d', KeyModifiers::CONTROL | KeyModifiers::ALT),
            ] {
                assert_eq!(
                    tab.on_event(KeyEvent::new(KeyCode::Char(letter), modifiers), &mut state)
                        .unwrap(),
                    EventOutcome::Bubble
                );
                assert_eq!(state.vertical_offset(), selected_row);
                assert_eq!(state.data_vertical_scroll(), scroll);
                assert_eq!(state.visualize(), &selection);
            }
        }
    }
}
