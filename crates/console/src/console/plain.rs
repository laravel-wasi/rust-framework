//! Table styling on WebAssembly, where `comfy-table` is built without its terminal support because
//! `crossterm` has no build there. Listings keep their layout and lose their colors: the calls that
//! color a cell or ask about the terminal exist with the same names and do nothing.

use comfy_table::{Cell, Table};

use super::color::Colors;
use super::theme::Tone;

/// Stands in for `comfy_table::Color`.
#[derive(Clone, Copy, Debug)]
pub struct Color;

impl Tone {
    /// This tone as a table cell color, for listings.
    #[must_use]
    pub fn table(self, _colors: Colors) -> Color {
        Color
    }
}

/// `Cell::fg`, which `comfy-table` only has with terminal support.
pub trait PlainCell {
    /// Leaves the cell uncolored.
    #[must_use]
    fn fg(self, color: Color) -> Self;
}

impl PlainCell for Cell {
    fn fg(self, _color: Color) -> Self {
        self
    }
}

/// The terminal settings of `Table`, which `comfy-table` only has with terminal support.
pub trait PlainTable {
    /// Does nothing: the table never looks for a terminal.
    fn force_no_tty(&mut self) -> &mut Self;
    /// Does nothing: there is no styling to enforce.
    fn enforce_styling(&mut self) -> &mut Self;
}

impl PlainTable for Table {
    fn force_no_tty(&mut self) -> &mut Self {
        self
    }

    fn enforce_styling(&mut self) -> &mut Self {
        self
    }
}
