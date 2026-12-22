package com.nhannv.p2p.ui;

import javafx.geometry.Pos;
import javafx.scene.control.Label;
import javafx.scene.layout.VBox;
import javafx.scene.paint.Color;
import org.kordamp.ikonli.feather.Feather;
import org.kordamp.ikonli.javafx.FontIcon;

/** Các helper dựng thành phần giao diện dùng chung (icon vector, placeholder rỗng) tách khỏi MainController. */
final class UiFactory {

    private UiFactory() {
    }

    static FontIcon icon(Feather featherIcon, int size, String hexColor) {
        FontIcon fi = new FontIcon(featherIcon);
        fi.setIconSize(size);
        if (hexColor != null && !hexColor.isBlank()) {
            fi.setIconColor(Color.web(hexColor));
        }
        return fi;
    }

    static VBox createCraftedPlaceholder(Feather featherIcon, String title, String subtitle) {
        VBox box = new VBox(6);
        box.getStyleClass().add("empty-placeholder-box");
        box.setAlignment(Pos.CENTER);

        FontIcon iconNode = icon(featherIcon, 28, "#6E7681");
        Label titleLabel = new Label(title);
        titleLabel.getStyleClass().add("empty-placeholder-title");

        box.getChildren().addAll(iconNode, titleLabel);
        if (subtitle != null && !subtitle.isBlank()) {
            Label subLabel = new Label(subtitle);
            subLabel.getStyleClass().add("empty-placeholder-subtitle");
            box.getChildren().add(subLabel);
        }
        return box;
    }
}
