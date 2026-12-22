package com.nhannv.p2p.ui;

import com.nhannv.p2p.MainApplication;
import com.nhannv.p2p.ai.AIManager;
import com.nhannv.p2p.ai.GeminiAIService;
import com.nhannv.p2p.ai.FileContentExtractor;
import com.nhannv.p2p.ai.HeuristicOfflineAIService;
import com.nhannv.p2p.ai.NetworkDiagnosticContext;
import com.nhannv.p2p.model.Peer;
import com.nhannv.p2p.model.SharedFile;
import com.nhannv.p2p.model.TransferHistoryItem;
import com.nhannv.p2p.network.DiscoveryService;
import com.nhannv.p2p.network.DownloadManager;
import com.nhannv.p2p.network.DownloadResult;
import com.nhannv.p2p.network.FileSenderTask;
import com.nhannv.p2p.network.P2PServer;
import com.nhannv.p2p.network.PeerDiscoveryListener;
import com.nhannv.p2p.util.HistoryCsvExporter;
import com.nhannv.p2p.util.PeerPinStore;
import com.nhannv.p2p.util.SharedFileSearch;
import com.nhannv.p2p.util.AppThreadPool;
import com.nhannv.p2p.util.BandwidthLimiter;
import com.nhannv.p2p.util.CryptoUtil;
import com.nhannv.p2p.util.FirewallUtil;
import com.nhannv.p2p.util.HashUtil;
import com.nhannv.p2p.util.SharedFolderManager;
import javafx.animation.FadeTransition;
import javafx.animation.KeyFrame;
import javafx.animation.Timeline;
import javafx.application.Platform;
import javafx.beans.binding.Bindings;
import javafx.beans.property.ReadOnlyStringWrapper;
import javafx.collections.FXCollections;
import javafx.collections.ObservableList;
import javafx.collections.transformation.FilteredList;
import javafx.concurrent.Task;
import javafx.concurrent.Worker;
import javafx.event.ActionEvent;
import javafx.fxml.FXML;
import javafx.fxml.FXMLLoader;
import javafx.geometry.Pos;
import javafx.geometry.Side;
import javafx.scene.Node;
import javafx.scene.chart.AreaChart;
import javafx.scene.chart.NumberAxis;
import javafx.scene.chart.XYChart;
import javafx.scene.control.Alert;
import javafx.scene.control.Button;
import javafx.scene.control.ButtonType;
import javafx.scene.control.CheckBox;
import javafx.scene.control.ComboBox;
import javafx.scene.control.ContentDisplay;
import javafx.scene.control.ContextMenu;
import javafx.scene.control.Label;
import javafx.scene.control.ListCell;
import javafx.scene.control.ListView;
import javafx.scene.control.MenuItem;
import javafx.scene.control.ProgressBar;
import javafx.scene.control.TableCell;
import javafx.scene.control.TableColumn;
import javafx.scene.control.TableView;
import javafx.scene.control.TextArea;
import javafx.scene.control.TextField;
import javafx.scene.control.TextInputDialog;
import javafx.scene.control.Tooltip;
import javafx.scene.input.Clipboard;
import javafx.scene.input.ClipboardContent;
import javafx.scene.input.Dragboard;
import javafx.scene.input.TransferMode;
import javafx.scene.layout.HBox;
import javafx.scene.layout.Priority;
import javafx.scene.layout.Region;
import javafx.scene.layout.StackPane;
import javafx.scene.layout.VBox;
import javafx.scene.paint.Color;
import javafx.scene.shape.Circle;
import javafx.stage.DirectoryChooser;
import javafx.stage.FileChooser;
import javafx.stage.Window;
import javafx.util.Duration;
import org.kordamp.ikonli.feather.Feather;
import org.kordamp.ikonli.javafx.FontIcon;

import static com.nhannv.p2p.ui.UiFactory.createCraftedPlaceholder;
import static com.nhannv.p2p.ui.UiFactory.icon;
import java.io.BufferedWriter;
import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.OutputStreamWriter;
import java.net.BindException;
import java.net.InetAddress;
import java.net.URL;
import java.net.UnknownHostException;
import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Controller trung tâm của {@code MainView.fxml} — Áp dụng trọn vẹn hệ thống thiết kế
 * <b>JavaFX Crafted Desktop UI</b> (Linear / LocalSend / Fluent Design System) cùng toàn bộ
 * các tính năng từ Milestone 1 đến Milestone 6 Enterprise.
 */
public class MainController implements PeerDiscoveryListener {

    private static final String STATUS_PREFIX = "Trạng thái: ";
    private static final DateTimeFormatter TIME_FORMATTER = DateTimeFormatter.ofPattern("HH:mm:ss");
    private static final int SPEED_WINDOW_SECONDS = 30;

    // --- 1. Top Header Bar & Network Identity Pills ---
    @FXML
    private Label brandTitleLabel;

    @FXML
    private Label serverStatusPill;

    @FXML
    private Label lanIpPillLabel;

    @FXML
    private Label radminIpPillLabel;

    @FXML
    private Label pinStatusPillLabel;

    @FXML
    private Button aiProviderPillButton;

    @FXML
    private Button firewallConfigButton;

    @FXML
    private Button themeToggleButton;

    // --- 2. Left Sidebar: Device Radar & Security PIN / Invite Card ---
    @FXML
    private TextField directIpTextField;

    @FXML
    private Button connectDirectIpButton;

    @FXML
    private CheckBox pinEnableCheckBox;

    @FXML
    private TextField myPinTextField;

    @FXML
    private Button copyInviteTokenButton;

    @FXML
    private CheckBox askPushConfirmCheckBox;

    @FXML
    private TextField peerPinTextField;

    @FXML
    private ListView<Peer> peerListView;

    @FXML
    private Label peerCountLabel;

    @FXML
    private Button deepScanButton;

    @FXML
    private Label sharedFolderLabel;

    // --- 3. Center Workspace: Tab 1 (Files & Chunk Matrix), Tab 2 (CSV History), Tab 3 (Encrypted Chat) ---
    @FXML
    private Label searchIconHolder;

    @FXML
    private TextField searchTextField;

    @FXML
    private Button aiPreviewFileButton;

    @FXML
    private Button shareFolderZipButton;

    @FXML
    private Button chooseSharedFolderButton;

    @FXML
    private Button refreshFilesButton;

    @FXML
    private TableView<SharedFile> sharedFileTable;

    @FXML
    private TableColumn<SharedFile, String> fileNameColumn;

    @FXML
    private TableColumn<SharedFile, String> fileSizeColumn;

    @FXML
    private TableColumn<SharedFile, String> fileSourcesColumn;

    @FXML
    private TableColumn<SharedFile, String> fileOwnerColumn;

    @FXML
    private TableColumn<SharedFile, String> fileHashColumn;

    @FXML
    private TableColumn<SharedFile, String> fileActionColumn;

    @FXML
    private HBox chunkMatrixContainer;

    @FXML
    private Button aiDiagnoseNetworkButton;

    @FXML
    private TextArea networkLogArea;

    @FXML
    private Label historyCountLabel;

    @FXML
    private Button exportCsvButton;

    @FXML
    private TableView<TransferHistoryItem> historyTable;

    @FXML
    private TableColumn<TransferHistoryItem, String> historyTimeColumn;

    @FXML
    private TableColumn<TransferHistoryItem, String> historyFileColumn;

    @FXML
    private TableColumn<TransferHistoryItem, String> historySizeColumn;

    @FXML
    private TableColumn<TransferHistoryItem, String> historyPeerColumn;

    @FXML
    private TableColumn<TransferHistoryItem, String> historyDirectionColumn;

    @FXML
    private TableColumn<TransferHistoryItem, String> historySpeedColumn;

    @FXML
    private TableColumn<TransferHistoryItem, String> historyDurationColumn;

    @FXML
    private TableColumn<TransferHistoryItem, String> historyHashStatusColumn;

    @FXML
    private TextArea chatHistoryArea;

    @FXML
    private TextField chatInputField;

    @FXML
    private Button sendChatButton;

    @FXML
    private Button broadcastChatButton;

    // --- 4. Bottom Transfer Dock: Status, Speed Metric, 6px Progress, AreaChart & Controls ---
    @FXML
    private Label statusLabel;

    @FXML
    private Label liveSpeedBadgeLabel;

    @FXML
    private ProgressBar transferProgressBar;

    @FXML
    private ComboBox<String> bandwidthLimitComboBox;

    @FXML
    private AreaChart<Number, Number> speedTelemetryChart;

    @FXML
    private NumberAxis speedTimeAxis;

    @FXML
    private NumberAxis speedValueAxis;

    @FXML
    private Button downloadSelectedButton;

    @FXML
    private Button chooseFileButton;

    @FXML
    private Button pushFolderButton;

    @FXML
    private Button pauseButton;

    @FXML
    private Button resumeButton;

    @FXML
    private Button cancelButton;

    // --- 5. Multi-Page Sidebar Navigation Rail, Viewport & Cross-Page Quick Links ---
    @FXML
    private StackPane contentStackPane;

    @FXML
    private Button navFilesButton;

    @FXML
    private Button navPeersButton;

    @FXML
    private Button navTelemetryButton;

    @FXML
    private Button navChatHistoryButton;

    @FXML
    private Button navSettingsButton;

    @FXML
    private Button sidebarSwitchPeerButton;

    @FXML
    private Label sidebarActivePeerNameLabel;

    @FXML
    private Label sidebarActivePeerIpLabel;

    @FXML
    private HBox miniTransferStatusBox;

    @FXML
    private HBox bottomProcessControlsBox;

    @FXML
    private Button miniOpenTelemetryButton;

    // Root containers of the 5 modular FXML pages
    @FXML
    private VBox filesPageRoot;

    @FXML
    private VBox peersPageRoot;

    @FXML
    private VBox telemetryPageRoot;

    @FXML
    private VBox chatHistoryPageRoot;

    @FXML
    private VBox settingsPageRoot;

    // Cross-page quick-link buttons inside the 5 sub-pages
    @FXML
    private Button navToTelemetryFromFilesButton;

    @FXML
    private Label activePeerDetailLabel;

    @FXML
    private Button peerViewFilesLinkButton;

    @FXML
    private Button peerSendFileLinkButton;

    @FXML
    private Button peerSendFolderLinkButton;

    @FXML
    private Button peerOpenChatLinkButton;

    @FXML
    private Button peerOpenSettingsLinkButton;

    @FXML
    private Button backToFilesFromTelemetryButton;

    @FXML
    private Button telemetryJumpToQosButton;

    @FXML
    private ComboBox<Peer> chatTargetPeerComboBox;

    @FXML
    private Button chatSelectPeerLinkButton;

    @FXML
    private Button settingsChooseFolderButton;

    @FXML
    private Button settingsGoToFilesButton;

    @FXML
    private Button settingsAiConfigButton;

    private boolean initializingSubPages = false;

    private final ObservableList<Peer> peerList = FXCollections.observableArrayList();
    private final List<SharedFile> rawFileEntries = new ArrayList<>();
    private final ObservableList<SharedFile> masterFileList = FXCollections.observableArrayList();
    private FilteredList<SharedFile> filteredFileList;
    private final ObservableList<TransferHistoryItem> historyList = FXCollections.observableArrayList();

    private final Region[] chunkMatrixCells = new Region[DownloadManager.MATRIX_CHUNK_COUNT];

    private final SharedFolderManager sharedFolderManager = new SharedFolderManager();
    private final DownloadManager downloadManager = new DownloadManager(this::appendNetworkLog);
    private DiscoveryService discoveryService;
    private P2PServer p2pServer;

    private final AtomicReference<Double> latestSpeedSampleMBps = new AtomicReference<>(0.0);
    private XYChart.Series<Number, Number> speedSeries;
    private Timeline speedChartTimeline;
    private int chartElapsedSeconds = 0;

    @FXML
    private void initialize() {
        if (initializingSubPages) {
            return;
        }
        initializingSubPages = true;
        loadModularSubPages();

        // --- 1. Gắn Vector Icons (Ikonli Feather) sắc nét cho toàn bộ nút bấm & nhãn ---
        configureVectorIcons();
        configureHeaderQuickLinks();

        // --- 2. Khởi tạo mã PIN bảo mật & Radar Thiết bị (Custom ListCell<Peer>) ---
        initializeSecurityPinControls();

        peerListView.setItems(peerList);
        peerListView.setPlaceholder(createCraftedPlaceholder(
                Feather.RADIO,
                "Đang dò tìm thiết bị...",
                ""
        ));
        peerCountLabel.textProperty().bind(Bindings.size(peerList).asString("(%d)"));

        if (chatTargetPeerComboBox != null) {
            chatTargetPeerComboBox.setItems(peerList);
            chatTargetPeerComboBox.getSelectionModel().selectedItemProperty().addListener((obs, oldP, newP) -> {
                if (newP != null && !newP.equals(peerListView.getSelectionModel().getSelectedItem())) {
                    peerListView.getSelectionModel().select(newP);
                }
            });
        }

        peerListView.getSelectionModel().selectedItemProperty().addListener((obs, oldPeer, selectedPeer) -> {
            updateSelectedPeerContextUI(selectedPeer);
            if (chatTargetPeerComboBox != null && selectedPeer != null
                    && !selectedPeer.equals(chatTargetPeerComboBox.getValue())) {
                chatTargetPeerComboBox.setValue(selectedPeer);
            }
            if (selectedPeer != null) {
                fetchFilesFromPeersAsync(List.of(selectedPeer));
            }
        });
        updateSelectedPeerContextUI(null);

        setupPeerListCustomCardCells();

        // --- 3. Khởi tạo Bảng Tệp Chia Sẻ với Custom TableCell (SHA-256 Badge, Monospace Size) ---
        configureSharedFileTableColumns();
        sharedFileTable.setPlaceholder(createCraftedPlaceholder(
                Feather.INBOX,
                "Chưa có tệp chia sẻ",
                ""
        ));

        filteredFileList = new FilteredList<>(masterFileList, file -> true);
        sharedFileTable.setItems(filteredFileList);

        searchTextField.textProperty().addListener((obs, oldQuery, newQuery) -> {
            String keyword = (newQuery == null) ? "" : newQuery.trim().toLowerCase(Locale.ROOT);
            filteredFileList.setPredicate(file -> SharedFileSearch.matches(file, keyword));
        });

        setupSharedTableDragAndDrop();

        // --- 4. Khởi tạo Bản đồ 32 phân đoạn (BitTorrent Chunk Matrix) & Đồ thị tốc độ Dock ---
        initializeChunkMatrixBar();
        initializeSpeedTelemetryChart();

        // --- 5. Khởi tạo Bảng Lịch sử truyền tải & Bộ giới hạn băng thông QoS ---
        initializeHistoryTable();
        initializeBandwidthLimiterComboBox();

        downloadManager.setAuthPinSupplier(this::getPeerAuthPinInput);
        downloadManager.setAuthPinResolver(this::pinForEndpoint);
        downloadManager.setSpeedSampleCallback(this::recordSpeedSample);
        downloadManager.setHistoryCallback(this::recordTransferHistory);
        downloadManager.setChunkMatrixCallback(this::updateChunkMatrixCell);

        updateSharedFolderLabel();
        refreshHeaderIpBadges();
        refreshAiProviderPill();
        appendNetworkLog("Khởi tạo P2P File Sharing — Multi-Page Crafted Desktop UI & AI-Augmented P2P ("
                + AIManager.getInstance().getActiveProviderBadgeText() + ")...");
        appendChatLog("Hệ thống", "Kênh Chat P2P bảo mật đầu-cuối (AES-256-GCM) đã sẵn sàng.");
        logDetectedPhysicalSubnets();
        checkFirewallStatusAsync();

        // Mặc định mở Trang 1 (Kho Tệp Chia Sẻ)
        switchToPage(filesPageRoot, navFilesButton);

        // --- 6. Khởi động dịch vụ mạng & NIO WatchService ---
        startDiscovery();
        startP2PServer();
        scanLocalSharedFolderAsync();
        startSharedFolderRealTimeWatcher();
    }

    // ------------------------------------------------------------------------------------------
    // MULTI-PAGE FXML LOADER & SIDEBAR NAVIGATION ROUTER (5 LINKED PAGES)
    // ------------------------------------------------------------------------------------------

    private void loadModularSubPages() {
        if (contentStackPane == null) {
            return;
        }
        contentStackPane.getChildren().clear();
        String[] pagePaths = {
                "/com/nhannv/p2p/layout/pages/FilesPage.fxml",
                "/com/nhannv/p2p/layout/pages/PeersPage.fxml",
                "/com/nhannv/p2p/layout/pages/TelemetryPage.fxml",
                "/com/nhannv/p2p/layout/pages/ChatHistoryPage.fxml",
                "/com/nhannv/p2p/layout/pages/SettingsPage.fxml"
        };
        for (String path : pagePaths) {
            URL url = MainController.class.getResource(path);
            if (url == null) {
                throw new IllegalStateException("Không tìm thấy giao diện trang con: " + path);
            }
            try {
                FXMLLoader loader = new FXMLLoader(url);
                loader.setController(this);
                Node pageNode = loader.load();
                pageNode.setVisible(false);
                pageNode.setManaged(false);
                contentStackPane.getChildren().add(pageNode);
            } catch (IOException e) {
                throw new IllegalStateException("Lỗi nạp trang FXML " + path + ": " + e.getMessage(), e);
            }
        }
    }

    private void switchToPage(Node targetPage, Button activeNavButton) {
        if (contentStackPane == null || targetPage == null) {
            return;
        }
        this.currentNavButton = activeNavButton;
        clearNavBadge(activeNavButton);
        for (Node child : contentStackPane.getChildren()) {
            boolean isTarget = (child == targetPage);
            child.setVisible(isTarget);
            child.setManaged(isTarget);
        }

        List<Button> navButtons = List.of(
                navFilesButton,
                navPeersButton,
                navTelemetryButton,
                navChatHistoryButton,
                navSettingsButton
        );
        for (Button btn : navButtons) {
            if (btn == null) {
                continue;
            }
            if (btn == activeNavButton) {
                if (!btn.getStyleClass().contains("nav-rail-button-active")) {
                    btn.getStyleClass().add("nav-rail-button-active");
                }
            } else {
                btn.getStyleClass().remove("nav-rail-button-active");
            }
        }

        FadeTransition ft = new FadeTransition(Duration.millis(130), targetPage);
        ft.setFromValue(0.65);
        ft.setToValue(1.0);
        ft.play();
    }

    @FXML
    private void handleShowFilesPage() {
        switchToPage(filesPageRoot, navFilesButton);
    }

    @FXML
    private void handleShowPeersPage() {
        switchToPage(peersPageRoot, navPeersButton);
    }

    @FXML
    private void handleShowTelemetryPage() {
        switchToPage(telemetryPageRoot, navTelemetryButton);
    }

    @FXML
    private void handleShowChatHistoryPage() {
        switchToPage(chatHistoryPageRoot, navChatHistoryButton);
    }

    @FXML
    private void handleShowSettingsPage() {
        switchToPage(settingsPageRoot, navSettingsButton);
    }

    @FXML
    private void handleJumpToSelectedPeerFiles() {
        Peer selectedPeer = (peerListView != null) ? peerListView.getSelectionModel().getSelectedItem() : null;
        if (selectedPeer != null) {
            fetchFilesFromPeersAsync(List.of(selectedPeer));
            if (searchTextField != null) {
                searchTextField.setText(selectedPeer.ipAddress());
            }
            setStatus("Đang lọc danh sách tệp chia sẻ của Peer " + selectedPeer.hostName() + " (" + selectedPeer.endpoint() + ")");
        } else if (searchTextField != null) {
            searchTextField.clear();
        }
        switchToPage(filesPageRoot, navFilesButton);
    }

    @FXML
    private void handleJumpToSelectedPeerChat() {
        Peer selectedPeer = (peerListView != null) ? peerListView.getSelectionModel().getSelectedItem() : null;
        switchToPage(chatHistoryPageRoot, navChatHistoryButton);
        if (chatInputField != null) {
            if (selectedPeer != null) {
                chatInputField.setPromptText("Nhập tin nhắn mã hóa AES-256-GCM gửi tới " + selectedPeer.hostName() + " (" + selectedPeer.endpoint() + ")...");
            }
            chatInputField.requestFocus();
        }
    }

    private void updateSelectedPeerContextUI(Peer selectedPeer) {
        if (selectedPeer == null) {
            if (sidebarActivePeerNameLabel != null) {
                sidebarActivePeerNameLabel.setText("Chưa chọn");
            }
            if (sidebarActivePeerIpLabel != null) {
                sidebarActivePeerIpLabel.setText("—");
            }
            if (activePeerDetailLabel != null) {
                activePeerDetailLabel.setText("Chưa chọn thiết bị");
            }
        } else {
            String lockInfo = selectedPeer.pinProtected() ? " [PIN]" : "";
            String rttInfo = (selectedPeer.latencyMs() >= 0) ? (" • " + selectedPeer.latencyMs() + " ms") : "";
            if (sidebarActivePeerNameLabel != null) {
                sidebarActivePeerNameLabel.setText(selectedPeer.hostName() + lockInfo);
            }
            if (sidebarActivePeerIpLabel != null) {
                sidebarActivePeerIpLabel.setText(selectedPeer.endpoint() + rttInfo);
            }
            if (activePeerDetailLabel != null) {
                activePeerDetailLabel.setText(selectedPeer.hostName() + " (" + selectedPeer.endpoint() + ")" + lockInfo + rttInfo);
            }
        }
    }

    private void configureHeaderQuickLinks() {
        if (lanIpPillLabel != null) {
            lanIpPillLabel.setOnMouseClicked(e -> handleShowPeersPage());
            lanIpPillLabel.setTooltip(new Tooltip("Mở Radar Thiết Bị"));
        }
        if (radminIpPillLabel != null) {
            radminIpPillLabel.setOnMouseClicked(e -> handleShowPeersPage());
            radminIpPillLabel.setTooltip(new Tooltip("Mở Radar Thiết Bị"));
        }
        if (miniTransferStatusBox != null) {
            Tooltip.install(miniTransferStatusBox, new Tooltip("Mở Trạm Truyền Tải"));
        }
    }

    // ------------------------------------------------------------------------------------------
    // CẤU HÌNH VECTOR ICONS (IKONLI FEATHER) & CUSTOM CELLS CHUẨN CRAFTED UI
    // ------------------------------------------------------------------------------------------

    private void configureVectorIcons() {
        if (brandTitleLabel != null) {
            brandTitleLabel.setGraphic(icon(Feather.SHARE_2, 16, "#3B82F6"));
            brandTitleLabel.setGraphicTextGap(8);
        }
        if (serverStatusPill != null) {
            serverStatusPill.setGraphic(icon(Feather.ACTIVITY, 12, "#10B981"));
            serverStatusPill.setGraphicTextGap(5);
        }
        if (lanIpPillLabel != null) {
            lanIpPillLabel.setGraphic(icon(Feather.WIFI, 12, "#3B82F6"));
            lanIpPillLabel.setGraphicTextGap(5);
        }
        if (radminIpPillLabel != null) {
            radminIpPillLabel.setGraphic(icon(Feather.SHIELD, 12, "#8B949E"));
            radminIpPillLabel.setGraphicTextGap(5);
        }
        if (pinStatusPillLabel != null) {
            pinStatusPillLabel.setGraphic(icon(Feather.LOCK, 12, "#8B949E"));
            pinStatusPillLabel.setGraphicTextGap(5);
        }
        if (aiProviderPillButton != null) {
            aiProviderPillButton.setGraphic(icon(Feather.CPU, 12, "#3B82F6"));
            aiProviderPillButton.setGraphicTextGap(5);
        }
        if (firewallConfigButton != null) {
            firewallConfigButton.setGraphic(icon(Feather.SHIELD, 13, "#FFFFFF"));
        }
        if (themeToggleButton != null) {
            updateThemeButtonGraphic(MainApplication.isDarkThemeActive());
        }
        if (connectDirectIpButton != null) {
            connectDirectIpButton.setGraphic(icon(Feather.LINK, 13, "#FFFFFF"));
        }
        if (copyInviteTokenButton != null) {
            copyInviteTokenButton.setGraphic(icon(Feather.COPY, 13, "#FFFFFF"));
        }
        if (deepScanButton != null) {
            deepScanButton.setGraphic(icon(Feather.RADIO, 13, "#059669"));
        }
        if (searchIconHolder != null) {
            searchIconHolder.setGraphic(icon(Feather.SEARCH, 14, "#8B949E"));
        }
        if (aiPreviewFileButton != null) {
            aiPreviewFileButton.setGraphic(icon(Feather.ZAP, 13, "#7C3AED"));
        }
        if (shareFolderZipButton != null) {
            shareFolderZipButton.setGraphic(icon(Feather.ARCHIVE, 13, "#D97706"));
        }
        if (chooseSharedFolderButton != null) {
            chooseSharedFolderButton.setGraphic(icon(Feather.FOLDER, 13, "#0D9488"));
        }
        if (refreshFilesButton != null) {
            refreshFilesButton.setGraphic(icon(Feather.REFRESH_CW, 13, "#2563EB"));
        }
        if (aiDiagnoseNetworkButton != null) {
            aiDiagnoseNetworkButton.setGraphic(icon(Feather.ACTIVITY, 13, "#FFFFFF"));
        }
        if (exportCsvButton != null) {
            exportCsvButton.setGraphic(icon(Feather.DOWNLOAD, 13, "#FFFFFF"));
        }
        if (sendChatButton != null) {
            sendChatButton.setGraphic(icon(Feather.SEND, 13, "#FFFFFF"));
        }
        if (broadcastChatButton != null) {
            broadcastChatButton.setGraphic(icon(Feather.RADIO, 13, "#FFFFFF"));
        }
        if (downloadSelectedButton != null) {
            downloadSelectedButton.setGraphic(icon(Feather.DOWNLOAD_CLOUD, 14, "#FFFFFF"));
        }
        if (chooseFileButton != null) {
            chooseFileButton.setGraphic(icon(Feather.UPLOAD, 13, "#FFFFFF"));
        }
        if (pushFolderButton != null) {
            pushFolderButton.setGraphic(icon(Feather.FOLDER_PLUS, 13, "#FFFFFF"));
        }
        if (pauseButton != null) {
            pauseButton.setGraphic(icon(Feather.PAUSE, 13, "#D97706"));
        }
        if (resumeButton != null) {
            resumeButton.setGraphic(icon(Feather.PLAY, 13, "#059669"));
        }
        if (cancelButton != null) {
            cancelButton.setGraphic(icon(Feather.X_CIRCLE, 13, "#E11D48"));
        }

        // --- Sidebar Navigation Rail Icons ---
        if (navFilesButton != null) {
            navFilesButton.setGraphic(icon(Feather.FOLDER, 15, "#3B82F6"));
            navFilesButton.setGraphicTextGap(10);
        }
        if (navPeersButton != null) {
            navPeersButton.setGraphic(icon(Feather.RADIO, 15, "#10B981"));
            navPeersButton.setGraphicTextGap(10);
        }
        if (navTelemetryButton != null) {
            navTelemetryButton.setGraphic(icon(Feather.ACTIVITY, 15, "#F59E0B"));
            navTelemetryButton.setGraphicTextGap(10);
        }
        if (navChatHistoryButton != null) {
            navChatHistoryButton.setGraphic(icon(Feather.MESSAGE_SQUARE, 15, "#7C3AED"));
            navChatHistoryButton.setGraphicTextGap(10);
        }
        if (navSettingsButton != null) {
            navSettingsButton.setGraphic(icon(Feather.SHIELD, 15, "#0D9488"));
            navSettingsButton.setGraphicTextGap(10);
        }

        // --- Cross-Page Action Link Icons ---
        if (navToTelemetryFromFilesButton != null) {
            navToTelemetryFromFilesButton.setGraphic(icon(Feather.BAR_CHART_2, 13, "#7C3AED"));
        }
        if (peerViewFilesLinkButton != null) {
            peerViewFilesLinkButton.setGraphic(icon(Feather.FOLDER, 13, "#FFFFFF"));
        }
        if (peerSendFileLinkButton != null) {
            peerSendFileLinkButton.setGraphic(icon(Feather.UPLOAD, 13, "#FFFFFF"));
        }
        if (peerSendFolderLinkButton != null) {
            peerSendFolderLinkButton.setGraphic(icon(Feather.FOLDER_PLUS, 13, "#FFFFFF"));
        }
        if (peerOpenChatLinkButton != null) {
            peerOpenChatLinkButton.setGraphic(icon(Feather.MESSAGE_CIRCLE, 13, "#FFFFFF"));
        }
        if (peerOpenSettingsLinkButton != null) {
            peerOpenSettingsLinkButton.setGraphic(icon(Feather.LOCK, 13, "#0D9488"));
        }
        if (backToFilesFromTelemetryButton != null) {
            backToFilesFromTelemetryButton.setGraphic(icon(Feather.ARROW_LEFT, 13, "#2563EB"));
        }
        if (telemetryJumpToQosButton != null) {
            telemetryJumpToQosButton.setGraphic(icon(Feather.SLIDERS, 12, "#D97706"));
        }
        if (chatSelectPeerLinkButton != null) {
            chatSelectPeerLinkButton.setGraphic(icon(Feather.USERS, 12, "#D97706"));
        }
        if (settingsChooseFolderButton != null) {
            settingsChooseFolderButton.setGraphic(icon(Feather.FOLDER, 13, "#D97706"));
        }
        if (settingsGoToFilesButton != null) {
            settingsGoToFilesButton.setGraphic(icon(Feather.EXTERNAL_LINK, 12, "#0D9488"));
        }
        if (settingsAiConfigButton != null) {
            settingsAiConfigButton.setGraphic(icon(Feather.CPU, 13, "#FFFFFF"));
        }
        if (miniOpenTelemetryButton != null) {
            miniOpenTelemetryButton.setGraphic(icon(Feather.ACTIVITY, 12, "#2563EB"));
        }
    }

    private void updateThemeButtonGraphic(boolean isDark) {
        if (themeToggleButton == null) {
            return;
        }
        if (isDark) {
            themeToggleButton.setText("Light Mode");
            themeToggleButton.setGraphic(icon(Feather.SUN, 13, "#D97706"));
        } else {
            themeToggleButton.setText("Dark Mode");
            themeToggleButton.setGraphic(icon(Feather.MOON, 13, "#2563EB"));
        }
    }

    /**
     * Custom {@link ListCell} cho danh sách Peer ở Sidebar bên trái (Tuyệt đối không dùng {@code toString()}):
     * Mỗi Peer là một Card gồm chấm tròn xanh lá ({@code Circle} 8px), Tên máy in đậm (13px),
     * icon khóa nếu bật PIN, badge độ trễ RTT {@code ms} và địa chỉ IP:Port font Monospace (11px) ở dòng dưới.
     */
    private void setupPeerListCustomCardCells() {
        peerListView.setFixedCellSize(-1);
        peerListView.setCellFactory(listView -> {
            ListCell<Peer> cell = new ListCell<>() {
                private final VBox cardRoot = new VBox(4);
                private final HBox topRow = new HBox(6);
                private final Circle onlineDot = new Circle(4.0);
                private final Label hostNameLabel = new Label();
                private final Region spacer = new Region();
                private final Label rttBadgeLabel = new Label();
                private final Label ipEndpointLabel = new Label();

                {
                    setContentDisplay(ContentDisplay.GRAPHIC_ONLY);
                    setPrefHeight(Region.USE_COMPUTED_SIZE);
                    setMinHeight(Region.USE_PREF_SIZE);
                    setMaxHeight(Region.USE_PREF_SIZE);

                    cardRoot.getStyleClass().add("peer-card-item");
                    topRow.setAlignment(Pos.CENTER_LEFT);
                    onlineDot.getStyleClass().add("peer-online-dot");
                    hostNameLabel.getStyleClass().add("peer-card-hostname");
                    HBox.setHgrow(spacer, Priority.ALWAYS);
                    rttBadgeLabel.getStyleClass().add("peer-rtt-badge");
                    ipEndpointLabel.getStyleClass().add("peer-card-ip");

                    topRow.getChildren().addAll(onlineDot, hostNameLabel, spacer, rttBadgeLabel);
                    cardRoot.getChildren().addAll(topRow, ipEndpointLabel);
                }

                @Override
                protected double computePrefHeight(double width) {
                    if (isEmpty() || getItem() == null || getGraphic() == null) {
                        return 44.0;
                    }
                    double innerWidth = width > 0
                            ? Math.max(0, width - snappedLeftInset() - snappedRightInset())
                            : -1;
                    return snappedTopInset() + cardRoot.prefHeight(innerWidth) + snappedBottomInset();
                }

                @Override
                protected double computeMinHeight(double width) {
                    return computePrefHeight(width);
                }

                @Override
                protected void updateItem(Peer peer, boolean empty) {
                    super.updateItem(peer, empty);
                    if (empty || peer == null) {
                        setText(null);
                        setGraphic(null);
                    } else {
                        hostNameLabel.setText(peer.hostName());
                        if (peer.pinProtected()) {
                            hostNameLabel.setGraphic(icon(Feather.LOCK, 11, "#F59E0B"));
                            hostNameLabel.setGraphicTextGap(4);
                        } else {
                            hostNameLabel.setGraphic(null);
                        }

                        if (peer.latencyMs() >= 0) {
                            rttBadgeLabel.setText(peer.latencyMs() + " ms");
                            rttBadgeLabel.setVisible(true);
                            rttBadgeLabel.setManaged(true);
                        } else {
                            rttBadgeLabel.setVisible(false);
                            rttBadgeLabel.setManaged(false);
                        }

                        ipEndpointLabel.setText(peer.endpoint());
                        setText(null);
                        setGraphic(cardRoot);
                    }
                    requestLayout();
                }
            };

            cell.setOnDragOver(event -> {
                if (!cell.isEmpty() && cell.getItem() != null && event.getDragboard().hasFiles()) {
                    event.acceptTransferModes(TransferMode.COPY);
                    if (cell.getGraphic() != null && !cell.getGraphic().getStyleClass().contains("peer-card-drop-target")) {
                        cell.getGraphic().getStyleClass().add("peer-card-drop-target");
                    }
                }
                event.consume();
            });

            cell.setOnDragExited(event -> {
                if (cell.getGraphic() != null) {
                    cell.getGraphic().getStyleClass().remove("peer-card-drop-target");
                }
                event.consume();
            });

            cell.setOnDragDropped(event -> {
                if (cell.getGraphic() != null) {
                    cell.getGraphic().getStyleClass().remove("peer-card-drop-target");
                }
                Peer targetPeer = cell.getItem();
                Dragboard db = event.getDragboard();
                boolean success = false;
                if (targetPeer != null && db.hasFiles()) {
                    for (File item : db.getFiles()) {
                        if (item.isDirectory()) {
                            packageAndPushDirectoryToPeer(item, targetPeer);
                            success = true;
                        } else if (item.isFile()) {
                            pushFileToPeer(item, targetPeer);
                            success = true;
                        }
                    }
                }
                event.setDropCompleted(success);
                event.consume();
            });

            return cell;
        });
    }

    /**
     * Cấu hình các cột của {@code sharedFileTable} với Custom {@link TableCell}:
     * <ul>
     *   <li>Cột Tên tệp: Kèm Vector Icon phân biệt tệp nén {@code .zip} và tệp thường.</li>
     *   <li>Cột Dung lượng: Căn phải ({@code CENTER_RIGHT}) và dùng font Monospace.</li>
     *   <li>Cột Nguồn tải: Hiển thị dạng Semantic Pill ({@code Swarm N Peers} hoặc {@code 1 Peer}).</li>
     *   <li>Cột Thiết bị sở hữu: Hiển thị font Monospace cho IP/Endpoint.</li>
     *   <li>Cột SHA-256: Hiển thị dạng thẻ code rút gọn {@code a8f5...92c1} kèm Tooltip full 64 ký tự và click để copy.</li>
     * </ul>
     */
    private void configureSharedFileTableColumns() {
        fileNameColumn.setCellValueFactory(cell -> new ReadOnlyStringWrapper(cell.getValue().fileName()));
        fileNameColumn.setCellFactory(col -> new TableCell<>() {
            private final HBox cellBox = new HBox(7);
            private final Label nameLabel = new Label();
            private final Label tagBadge = new Label();
            private final Label warningBadge = new Label();
            private final Tooltip aiTooltip = new Tooltip();

            {
                cellBox.setAlignment(Pos.CENTER_LEFT);
                tagBadge.getStyleClass().addAll("network-pill", "pill-neutral");
                warningBadge.getStyleClass().addAll("network-pill", "pill-warning");
                warningBadge.setText("Sensitive");
                cellBox.getChildren().addAll(nameLabel, warningBadge, tagBadge);
            }

            @Override
            protected void updateItem(String name, boolean empty) {
                super.updateItem(name, empty);
                if (empty || name == null || getTableRow() == null || getTableRow().getItem() == null) {
                    setText(null);
                    setGraphic(null);
                    setTooltip(null);
                } else {
                    SharedFile sf = getTableRow().getItem();
                    boolean isArchive = name.toLowerCase(Locale.ROOT).endsWith(".zip");
                    nameLabel.setGraphic(icon(isArchive ? Feather.ARCHIVE : Feather.FILE_TEXT, 14,
                            isArchive ? "#F59E0B" : "#3B82F6"));
                    nameLabel.setGraphicTextGap(8);
                    nameLabel.setText(name);

                    if (sf.hasSensitiveWarning()) {
                        warningBadge.setGraphic(icon(Feather.ALERT_TRIANGLE, 11, "#F59E0B"));
                        warningBadge.setGraphicTextGap(4);
                        warningBadge.setVisible(true);
                        warningBadge.setManaged(true);
                    } else {
                        warningBadge.setVisible(false);
                        warningBadge.setManaged(false);
                    }

                    String primaryTag = sf.primaryTagBadge();
                    if (!primaryTag.isBlank()) {
                        tagBadge.setText(primaryTag);
                        tagBadge.setVisible(true);
                        tagBadge.setManaged(true);
                    } else {
                        tagBadge.setVisible(false);
                        tagBadge.setManaged(false);
                    }

                    if (sf.hasAiMetadata() || sf.hasSensitiveWarning()) {
                        StringBuilder tip = new StringBuilder();
                        tip.append("Tệp: ").append(sf.fileName()).append(" (").append(sf.formattedSize()).append(")\n");
                        if (!sf.aiTags().isBlank()) {
                            tip.append("Thẻ ngữ nghĩa (AI Tags): ").append(sf.aiTags()).append("\n");
                        }
                        if (!sf.aiSummary().isBlank()) {
                            tip.append("Tóm tắt AI: ").append(sf.aiSummary());
                        }
                        if (sf.hasSensitiveWarning()) {
                            tip.append("\n[!] ").append(sf.sensitiveWarning());
                        }
                        aiTooltip.setText(tip.toString().trim());
                        setTooltip(aiTooltip);
                    } else {
                        setTooltip(null);
                    }

                    setText(null);
                    setGraphic(cellBox);
                }
            }
        });

        fileSizeColumn.setCellValueFactory(cell -> new ReadOnlyStringWrapper(cell.getValue().formattedSize()));
        fileSizeColumn.setCellFactory(col -> new TableCell<>() {
            {
                getStyleClass().add("cell-right-mono");
            }

            @Override
            protected void updateItem(String sizeText, boolean empty) {
                super.updateItem(sizeText, empty);
                setText(empty ? null : sizeText);
            }
        });

        fileSourcesColumn.setCellValueFactory(cell -> new ReadOnlyStringWrapper(cell.getValue().peerCountDisplay()));
        fileSourcesColumn.setCellFactory(col -> new TableCell<>() {
            private final Label badge = new Label();

            @Override
            protected void updateItem(String val, boolean empty) {
                super.updateItem(val, empty);
                if (empty || val == null || getTableRow() == null || getTableRow().getItem() == null) {
                    setGraphic(null);
                    setText(null);
                } else {
                    SharedFile sf = getTableRow().getItem();
                    badge.setText(val);
                    badge.getStyleClass().setAll("network-pill",
                            sf.peerCount() > 1 ? "pill-sync" : "pill-neutral");
                    setGraphic(badge);
                    setText(null);
                }
            }
        });

        fileOwnerColumn.setCellValueFactory(cell -> new ReadOnlyStringWrapper(cell.getValue().ownerDisplay()));
        fileOwnerColumn.setCellFactory(col -> new TableCell<>() {
            {
                getStyleClass().add("mono-text");
            }

            @Override
            protected void updateItem(String owner, boolean empty) {
                super.updateItem(owner, empty);
                setText(empty ? null : owner);
            }
        });

        fileHashColumn.setCellValueFactory(cell -> new ReadOnlyStringWrapper(cell.getValue().sha256Hash()));
        fileHashColumn.setCellFactory(col -> new TableCell<>() {
            private final Label hashBadge = new Label();
            private final Tooltip fullHashTooltip = new Tooltip();

            {
                hashBadge.getStyleClass().add("sha-code-badge");
                hashBadge.setOnMouseClicked(e -> {
                    if (getItem() != null && !getItem().isBlank()) {
                        ClipboardContent cc = new ClipboardContent();
                        cc.putString(getItem());
                        Clipboard.getSystemClipboard().setContent(cc);
                        setStatus("Đã copy mã SHA-256 đầy đủ (64 ký tự) vào Clipboard: " + HashUtil.shortHash(getItem()));
                    }
                });
            }

            @Override
            protected void updateItem(String fullHash, boolean empty) {
                super.updateItem(fullHash, empty);
                if (empty || fullHash == null || fullHash.isBlank()) {
                    setGraphic(null);
                    setText(null);
                } else {
                    hashBadge.setText(HashUtil.shortHash(fullHash));
                    hashBadge.setGraphic(icon(Feather.COPY, 11, "#3B82F6"));
                    hashBadge.setGraphicTextGap(5);
                    fullHashTooltip.setText("SHA-256 đầy đủ (Click để copy):\n" + fullHash);
                    Tooltip.install(hashBadge, fullHashTooltip);
                    setGraphic(hashBadge);
                    setText(null);
                }
            }
        });

        if (fileActionColumn != null) {
            fileActionColumn.setCellValueFactory(cell -> new ReadOnlyStringWrapper(cell.getValue().fileName()));
            fileActionColumn.setCellFactory(col -> new TableCell<>() {
                private final Button rowDownloadBtn = new Button("Tải xuống");

                {
                    rowDownloadBtn.getStyleClass().add("btn-table-download");
                    rowDownloadBtn.setGraphic(icon(Feather.DOWNLOAD_CLOUD, 12, "#FFFFFF"));
                    rowDownloadBtn.setGraphicTextGap(5);
                    rowDownloadBtn.setOnAction(e -> {
                        if (getTableRow() != null && getTableRow().getItem() != null) {
                            SharedFile sf = getTableRow().getItem();
                            sharedFileTable.getSelectionModel().select(sf);
                            downloadFileWithSaveDialog(sf);
                        }
                    });
                }

                @Override
                protected void updateItem(String item, boolean empty) {
                    super.updateItem(item, empty);
                    if (empty || getTableRow() == null || getTableRow().getItem() == null) {
                        setGraphic(null);
                        setText(null);
                    } else {
                        setAlignment(Pos.CENTER);
                        setGraphic(rowDownloadBtn);
                        setText(null);
                    }
                }
            });
        }
    }

    // ------------------------------------------------------------------------------------------
    // BẢO MẬT PIN, HỘP THOẠI PHÊ DUYỆT PUSH & MÃ MỜI 1-CLICK (host:port#PIN)
    // ------------------------------------------------------------------------------------------

    private boolean isPinMasked = true;

    private void initializeSecurityPinControls() {
        String securePin = CryptoUtil.generateSecurePin6();
        if (myPinTextField != null) {
            myPinTextField.setText(securePin);
        }
        if (pinEnableCheckBox != null) {
            pinEnableCheckBox.setSelected(false);
        }
        if (askPushConfirmCheckBox != null) {
            askPushConfirmCheckBox.setSelected(true);
        }
        if (pinStatusPillLabel != null) {
            pinStatusPillLabel.setOnMouseClicked(e -> {
                isPinMasked = !isPinMasked;
                boolean enabled = pinEnableCheckBox != null && pinEnableCheckBox.isSelected();
                String pin = (myPinTextField != null) ? myPinTextField.getText() : "";
                updatePinHeaderPill(enabled, pin);
            });
            pinStatusPillLabel.setTooltip(new Tooltip("Nhấp để ẩn/hiện mã PIN (Chế độ chống lộ khi chia sẻ màn hình)"));
        }
        updatePinHeaderPill(false, securePin);
    }

    private void updatePinHeaderPill(boolean enabled, String pin) {
        if (pinStatusPillLabel == null) {
            return;
        }
        if (enabled && pin != null && !pin.isBlank()) {
            String displayPin = isPinMasked ? "******" : pin;
            pinStatusPillLabel.setText("PIN: " + displayPin);
            pinStatusPillLabel.getStyleClass().setAll("network-pill", "pill-warning");
            pinStatusPillLabel.setGraphic(icon(Feather.LOCK, 12, "#F59E0B"));
        } else {
            pinStatusPillLabel.setText("PIN: OFF");
            pinStatusPillLabel.getStyleClass().setAll("network-pill", "pill-neutral");
            pinStatusPillLabel.setGraphic(icon(Feather.UNLOCK, 12, "#8B949E"));
        }
    }

    @FXML
    private void handlePinConfigChanged() {
        boolean enabled = pinEnableCheckBox != null && pinEnableCheckBox.isSelected();
        String pin = (myPinTextField == null || myPinTextField.getText() == null)
                ? ""
                : myPinTextField.getText().trim();

        if (p2pServer != null) {
            p2pServer.updateSecurityPinConfig(enabled, pin);
        }
        updatePinHeaderPill(enabled, pin);

        if (enabled) {
            appendNetworkLog("[BẢO MẬT PIN] Đã BẬT bảo vệ bằng mã PIN (******). Mọi yêu cầu tải/gửi tệp/chat tới máy bạn phải kèm đúng mã PIN này.");
            setStatus("Đã bật mã PIN bảo vệ (******).");
        } else {
            appendNetworkLog("[BẢO MẬT PIN] Đã TẮT mã PIN bảo vệ — cho phép truyền tệp tự do.");
            setStatus("Đã tắt mã PIN bảo vệ.");
        }
    }

    @FXML
    private void handlePushConfirmConfigChanged() {
        boolean askConfirm = askPushConfirmCheckBox != null && askPushConfirmCheckBox.isSelected();
        if (p2pServer != null) {
            p2pServer.setAskBeforeAcceptingPush(askConfirm);
        }
        String msg = askConfirm
                ? "Đã BẬT chế độ hỏi xác nhận (Accept/Reject) trước khi nhận tệp Push từ Peer khác."
                : "Đã TẮT chế độ hỏi xác nhận — tự động lưu tệp Push hợp lệ vào Downloads/.";
        appendNetworkLog(msg);
        setStatus(msg);
    }

    private Boolean promptUserForPushApproval(String senderAndFile, Long fileSizeBytes) {
        CompletableFuture<Boolean> decisionFuture = new CompletableFuture<>();
        runOnFxThread(() -> {
            Alert alert = new Alert(Alert.AlertType.CONFIRMATION);
            alert.setTitle("Yêu cầu gửi tệp trực tiếp (Incoming Push Request)");

            boolean dangerous = com.nhannv.p2p.util.PathUtil.isPotentiallyDangerousFile(senderAndFile);
            if (dangerous) {
                alert.setAlertType(Alert.AlertType.WARNING);
                alert.setHeaderText("CẢNH BÁO NGUY HIỂM: Tệp thực thi/kịch bản có nguy cơ độc hại!");
                alert.setContentText("CẢNH BÁO AN NINH: Peer từ xa muốn gửi tệp thực thi: " + senderAndFile
                        + "\nDung lượng: " + SharedFile.formatSize(fileSizeBytes == null ? 0L : fileSizeBytes)
                        + "\n\nCác tệp có đuôi mở rộng này có thể chứa mã độc thực thi trực tiếp trên máy của bạn."
                        + "\nBạn có THẬT SỰ tin tưởng người gửi và đồng ý nhận tệp này vào Downloads/ không?");
            } else {
                alert.setHeaderText("Một thiết bị Peer muốn gửi tệp vào máy của bạn!");
                alert.setContentText("Thông tin tệp: " + senderAndFile
                        + "\nDung lượng: " + SharedFile.formatSize(fileSizeBytes == null ? 0L : fileSizeBytes)
                        + "\n\nBạn có đồng ý nhận tệp này vào thư mục Downloads/ không?");
            }
            ButtonType acceptBtn = new ButtonType("Đồng ý nhận (Accept)");
            ButtonType rejectBtn = new ButtonType("Từ chối (Reject)");
            alert.getButtonTypes().setAll(acceptBtn, rejectBtn);

            Optional<ButtonType> result = alert.showAndWait();
            decisionFuture.complete(result.isPresent() && result.get() == acceptBtn);
        });

        try {
            return decisionFuture.get(30, TimeUnit.SECONDS);
        } catch (Exception e) {
            return false;
        }
    }

    @FXML
    private void handleCopyInviteToken() {
        String radminIp = DiscoveryService.detectRadminVpnIp();
        String lanIp = DiscoveryService.detectLocalLanIp();
        String bestHost = (radminIp != null && radminIp.startsWith("26.")) ? radminIp : lanIp;
        String myPin = (myPinTextField != null && myPinTextField.getText() != null)
                ? myPinTextField.getText().trim()
                : "";
        boolean pinOn = pinEnableCheckBox != null && pinEnableCheckBox.isSelected() && !myPin.isEmpty();

        String token = bestHost + ":" + P2PServer.DEFAULT_PORT + (pinOn ? ("#" + myPin) : "");

        ClipboardContent content = new ClipboardContent();
        content.putString(token);
        Clipboard.getSystemClipboard().setContent(content);

        String msg = "Đã copy Mã Mời 1-Click vào Clipboard: " + token;
        appendNetworkLog(msg);
        setStatus(msg);
    }

    private String getPeerAuthPinInput() {
        if (peerPinTextField == null || peerPinTextField.getText() == null) {
            return "";
        }
        return peerPinTextField.getText().trim();
    }

    @FXML
    private void handleConnectDirectIp() {
        String rawInput = (directIpTextField == null) ? "" : directIpTextField.getText();
        String trimmedInput = (rawInput == null) ? "" : rawInput.trim();
        if (trimmedInput.isEmpty()) {
            Alert alert = new Alert(Alert.AlertType.WARNING);
            alert.setTitle("Chưa nhập địa chỉ kết nối");
            alert.setHeaderText("Vui lòng nhập IP, host:port hoặc Mã mời (host:port#PIN)!");
            alert.setContentText("Ví dụ:\n• Mã mời 1-Click: 26.45.12.88:8889#4821\n• Internet TCP Tunnel: 0.tcp.ap.ngrok.io:14523");
            alert.showAndWait();
            return;
        }

        Peer.InviteToken invite = Peer.parseInviteToken(trimmedInput, P2PServer.DEFAULT_PORT);
        if (!invite.pin().isEmpty()) {
            // Lưu PIN riêng cho thiết bị này (không ghi đè ô "PIN đối tác" mặc định dùng cho các máy khác)
            peerPinStore.remember(invite.toHostPort().toEndpointString(), invite.pin());
            appendNetworkLog("Đã tự động nhận diện và lưu mã PIN (******) của thiết bị này từ Mã Mời!");
        }

        Peer.HostPort target = invite.toHostPort();
        String targetEndpoint = target.toEndpointString();

        if (connectDirectIpButton != null) {
            connectDirectIpButton.setDisable(true);
        }
        appendNetworkLog("Đang kết nối trực tiếp tới " + targetEndpoint + " (Đo độ trễ RTT & truy vấn LIST_FILES)...");

        Task<List<SharedFile>> connectTask = new Task<>() {
            private Peer connectedPeer;

            @Override
            protected List<SharedFile> call() throws Exception {
                updateProgress(-1, 1);
                updateMessage("Trạng thái: Đang kết nối TCP tới " + targetEndpoint + "...");

                if (discoveryService != null && target.port() == P2PServer.DEFAULT_PORT) {
                    discoveryService.sendDirectPing(target.host());
                }

                if (discoveryService != null) {
                    connectedPeer = discoveryService.connectAndVerifyPeerTcp(
                            target.host(),
                            target.port(),
                            4_000
                    );
                }
                if (connectedPeer == null) {
                    connectedPeer = new Peer(
                            target.host(),
                            target.port(),
                            "Peer-" + target.host(),
                            System.currentTimeMillis(),
                            false,
                            -1L
                    );
                }

                List<SharedFile> files = P2PServer.requestFileListFromPeer(connectedPeer, pinFor(connectedPeer));

                updateProgress(1.0, 1.0);
                updateMessage("Trạng thái: Đã kết nối thành công tới " + connectedPeer
                        + " (" + files.size() + " tệp chia sẻ)");
                return files;
            }
        };

        connectTask.setOnSucceeded(e -> {
            if (connectDirectIpButton != null) {
                connectDirectIpButton.setDisable(false);
            }
            List<SharedFile> remoteFiles = connectTask.getValue();

            Peer peerToSelect = findPeerByEndpoint(target.host(), target.port());
            String ownerName = (remoteFiles != null && !remoteFiles.isEmpty())
                    ? remoteFiles.get(0).ownerName()
                    : ("Peer-" + target.host());
            if (peerToSelect == null) {
                peerToSelect = new Peer(
                        target.host(),
                        target.port(),
                        ownerName,
                        System.currentTimeMillis(),
                        false,
                        1L
                );
                peerList.add(peerToSelect);
            }
            peerListView.getSelectionModel().select(peerToSelect);

            rawFileEntries.removeIf(f ->
                    f.ownerIp().equalsIgnoreCase(targetEndpoint)
                            || f.ownerIp().equalsIgnoreCase(target.host()));
            if (remoteFiles != null && !remoteFiles.isEmpty()) {
                addOrUpdateFileEntries(remoteFiles, false);
            } else {
                rebuildMergedFileTable();
            }

            appendNetworkLog("Kết nối trực tiếp thành công tới " + peerToSelect
                    + " -> Nhận được " + (remoteFiles == null ? 0 : remoteFiles.size()) + " tệp chia sẻ.");
        });

        connectTask.setOnFailed(e -> {
            if (connectDirectIpButton != null) {
                connectDirectIpButton.setDisable(false);
            }
            Throwable ex = connectTask.getException();
            String reason = (ex != null && ex.getMessage() != null) ? ex.getMessage() : "Không phản hồi";
            String msg = "Không kết nối được tới " + targetEndpoint + " (" + reason
                    + "). Hãy kiểm tra địa chỉ host:port hoặc Firewall!";
            setStatus(msg);
            appendNetworkLog("LỖI kết nối trực tiếp tới " + targetEndpoint + ": " + msg);
        });

        bindUiToTask(connectTask);
        AppThreadPool.execute(connectTask);
    }

    // ------------------------------------------------------------------------------------------
    // BẢN ĐỒ 32 MẢNH TẢI THỜI GIAN THỰC (BITTORRENT CHUNK MATRIX UI - PURE CSS CLASSES)
    // ------------------------------------------------------------------------------------------

    private void initializeChunkMatrixBar() {
        if (chunkMatrixContainer == null) {
            return;
        }
        chunkMatrixContainer.getChildren().clear();
        for (int i = 0; i < DownloadManager.MATRIX_CHUNK_COUNT; i++) {
            Region cell = new Region();
            cell.setPrefHeight(12);
            cell.setMinHeight(12);
            cell.setPrefWidth(18);
            HBox.setHgrow(cell, Priority.ALWAYS);
            applyChunkCellStyleClass(cell, DownloadManager.CHUNK_STATE_WAITING);
            chunkMatrixCells[i] = cell;
            chunkMatrixContainer.getChildren().add(cell);
        }
    }

    private void updateChunkMatrixCell(int chunkIndex, int state) {
        if (chunkIndex < 0 || chunkIndex >= chunkMatrixCells.length) {
            return;
        }
        runOnFxThread(() -> {
            Region cell = chunkMatrixCells[chunkIndex];
            if (cell != null) {
                applyChunkCellStyleClass(cell, state);
            }
        });
    }

    private static void applyChunkCellStyleClass(Region cell, int state) {
        String stateClass = switch (state) {
            case DownloadManager.CHUNK_STATE_ACTIVE_PRIMARY -> "chunk-active-primary";
            case DownloadManager.CHUNK_STATE_ACTIVE_SWARM -> "chunk-active-swarm";
            case DownloadManager.CHUNK_STATE_COMPLETED -> "chunk-completed";
            case DownloadManager.CHUNK_STATE_PAUSED_OR_RETRY -> "chunk-paused-error";
            default -> "chunk-waiting";
        };
        cell.getStyleClass().setAll("chunk-cell", stateClass);
    }

    // ------------------------------------------------------------------------------------------
    // CHIA SẺ & GỬI CẢ THƯ MỤC (FOLDER ZIP STREAMING) + KÉO THẢ
    // ------------------------------------------------------------------------------------------

    @FXML
    private void handleShareDirectoryAsZip() {
        DirectoryChooser chooser = new DirectoryChooser();
        chooser.setTitle("Chọn Thư mục để đóng gói ZIP và chia sẻ ngay");
        Window owner = (shareFolderZipButton != null && shareFolderZipButton.getScene() != null)
                ? shareFolderZipButton.getScene().getWindow()
                : null;
        File selectedDir = chooser.showDialog(owner);
        if (selectedDir == null) {
            return;
        }
        handleFilesDroppedIntoSharedTable(List.of(selectedDir));
    }

    @FXML
    private void handlePushDirectory() {
        Peer selectedPeer = peerListView.getSelectionModel().getSelectedItem();
        if (selectedPeer == null) {
            Alert alert = new Alert(Alert.AlertType.WARNING);
            alert.setTitle("Chưa chọn máy nhận (Peer)");
            alert.setHeaderText("Vui lòng chọn một Peer đang online ở danh sách bên trái!");
            alert.setContentText("Bạn cũng có thể kéo thả trực tiếp cả Thư mục vào thẻ Peer ở cột bên trái.");
            alert.showAndWait();
            return;
        }

        DirectoryChooser chooser = new DirectoryChooser();
        chooser.setTitle("Chọn Thư mục để đóng gói ZIP và Push tới " + selectedPeer.hostName());
        Window owner = (pushFolderButton != null && pushFolderButton.getScene() != null)
                ? pushFolderButton.getScene().getWindow()
                : null;
        File selectedDir = chooser.showDialog(owner);
        if (selectedDir == null) {
            return;
        }

        packageAndPushDirectoryToPeer(selectedDir, selectedPeer);
    }

    private void packageAndPushDirectoryToPeer(File directory, Peer targetPeer) {
        appendNetworkLog("Đang đóng gói ZIP thư mục \"" + directory.getName()
                + "\" (bộ đệm 64KB) để Push tới " + targetPeer.endpoint() + "...");

        Task<File> zipTask = new Task<>() {
            @Override
            protected File call() throws Exception {
                updateProgress(-1, 1);
                updateMessage("Trạng thái: Đang nén thư mục \"" + directory.getName() + ".zip\"...");
                return sharedFolderManager.packageDirectoryToSharedZip(directory);
            }
        };

        zipTask.setOnSucceeded(e -> {
            File zipFile = zipTask.getValue();
            if (zipFile != null && zipFile.exists()) {
                appendNetworkLog("Đã đóng gói xong \"" + zipFile.getName()
                        + "\" (" + SharedFile.formatSize(zipFile.length()) + ") -> Bắt đầu Push tới " + targetPeer.endpoint());
                pushFileToPeer(zipFile, targetPeer);
            }
        });

        zipTask.setOnFailed(e -> {
            Throwable ex = zipTask.getException();
            String err = (ex != null) ? ex.getMessage() : "Lỗi nén ZIP";
            appendNetworkLog("Lỗi khi đóng gói thư mục: " + err);
            setStatus("Lỗi nén thư mục: " + err);
        });

        bindUiToTask(zipTask);
        Thread t = new Thread(zipTask, "p2p-folder-zip-pusher");
        t.setDaemon(true);
        t.start();
    }

    // ------------------------------------------------------------------------------------------
    // BỘ GIỚI HẠN BĂNG THÔNG CHỦ ĐỘNG (TOKEN BUCKET QoS)
    // ------------------------------------------------------------------------------------------

    private void initializeBandwidthLimiterComboBox() {
        if (bandwidthLimitComboBox == null) {
            return;
        }
        bandwidthLimitComboBox.setItems(FXCollections.observableArrayList(
                "Không giới hạn",
                "20 MB/s",
                "10 MB/s",
                "5 MB/s",
                "2 MB/s",
                "512 KB/s"
        ));
        bandwidthLimitComboBox.getSelectionModel().selectFirst();
    }

    @FXML
    private void handleBandwidthLimitChanged() {
        if (bandwidthLimitComboBox == null) {
            return;
        }
        String selected = bandwidthLimitComboBox.getSelectionModel().getSelectedItem();
        if (selected == null) {
            return;
        }
        long bytesPerSec = switch (selected) {
            case "20 MB/s" -> 20L * 1024 * 1024;
            case "10 MB/s" -> 10L * 1024 * 1024;
            case "5 MB/s" -> 5L * 1024 * 1024;
            case "2 MB/s" -> 2L * 1024 * 1024;
            case "512 KB/s" -> 512L * 1024;
            default -> 0L;
        };
        BandwidthLimiter.getInstance().setMaxBytesPerSecond(bytesPerSec);
        String msg = (bytesPerSec <= 0L)
                ? "[QoS Bandwidth] Tốc độ truyền tải: Không giới hạn."
                : ("[QoS Bandwidth] Giới hạn băng thông tối đa: " + selected + " (Token Bucket).");
        appendNetworkLog(msg);
        setStatus(msg);
    }

    // ------------------------------------------------------------------------------------------
    // KÊNH CHAT P2P TỨC THỜI MÃ HÓA ĐẦU-CUỐI AES-256-GCM
    // ------------------------------------------------------------------------------------------

    @FXML
    private void handleSendChatMessage() {
        String text = (chatInputField == null || chatInputField.getText() == null)
                ? ""
                : chatInputField.getText().trim();
        if (text.isEmpty()) {
            return;
        }

        Peer selectedPeer = (chatTargetPeerComboBox != null && chatTargetPeerComboBox.getValue() != null)
                ? chatTargetPeerComboBox.getValue()
                : peerListView.getSelectionModel().getSelectedItem();
        if (selectedPeer == null) {
            if (!peerList.isEmpty()) {
                selectedPeer = peerList.get(0);
                peerListView.getSelectionModel().select(selectedPeer);
            } else if (directIpTextField != null && directIpTextField.getText() != null
                    && !directIpTextField.getText().trim().isEmpty()) {
                Peer.InviteToken invite = Peer.parseInviteToken(directIpTextField.getText().trim(), P2PServer.DEFAULT_PORT);
                selectedPeer = new Peer(invite.host(), invite.port(), "Peer-" + invite.host(), System.currentTimeMillis(), false, -1L);
            } else {
                Alert alert = new Alert(Alert.AlertType.WARNING);
                alert.setTitle("Chưa chọn Peer để gửi tin nhắn");
                alert.setHeaderText("Chưa có thiết bị Peer nào được chọn!");
                alert.setContentText("Hãy chọn một thiết bị ở hộp chọn góc trên hoặc kết nối tới một Peer trong trang Radar Thiết Bị.");
                alert.showAndWait();
                return;
            }
        }

        chatInputField.clear();
        sendEncryptedChatAsync(List.of(selectedPeer), text);
    }

    @FXML
    private void handleBroadcastChatMessage() {
        String text = (chatInputField == null || chatInputField.getText() == null)
                ? ""
                : chatInputField.getText().trim();
        if (text.isEmpty()) {
            return;
        }
        if (peerList.isEmpty()) {
            setStatus("Chưa có Peer nào đang online để gửi tin nhắn Broadcast.");
            return;
        }
        chatInputField.clear();
        sendEncryptedChatAsync(new ArrayList<>(peerList), text);
    }

    private void sendEncryptedChatAsync(List<Peer> recipients, String plainMessage) {
        String myName = resolveLocalComputerName();
        appendChatLog("Bạn -> " + (recipients.size() == 1 ? recipients.get(0).hostName() : ("Tất cả (" + recipients.size() + " Peers)")),
                plainMessage);

        AppThreadPool.execute(() -> {
            for (Peer peer : recipients) {
                try {
                    P2PServer.sendChatMessageToPeer(peer, myName, plainMessage, pinFor(peer));
                } catch (Exception e) {
                    String err = (e.getMessage() != null) ? e.getMessage() : e.getClass().getSimpleName();
                    if (isPinProblem(err)) {
                        // Sai/thiếu PIN: hỏi người dùng nhập PIN của thiết bị này rồi gửi lại 1 lần
                        Optional<String> newPin = askPinBlocking(peer.hostName(), peer.endpoint(), err);
                        if (newPin.isPresent()) {
                            try {
                                P2PServer.sendChatMessageToPeer(peer, myName, plainMessage, newPin.get());
                                appendChatLog("Hệ thống", "Đã gửi lại tin nhắn tới " + peer.hostName() + " sau khi nhập PIN.");
                                continue;
                            } catch (Exception retryError) {
                                err = (retryError.getMessage() != null)
                                        ? retryError.getMessage() : retryError.getClass().getSimpleName();
                            }
                        }
                    }
                    appendNetworkLog("Không gửi được tin nhắn Chat tới " + peer.endpoint() + ": " + err);
                    appendChatLog("Hệ thống", "Không gửi được tới " + peer.hostName() + " (" + peer.endpoint() + "): " + err);
                }
            }
        });
    }

    private void appendChatLog(String sender, String message) {
        String time = LocalTime.now().format(TIME_FORMATTER);
        String formatted = "[" + time + "] " + sender + ": " + message + "\n";
        runOnFxThread(() -> {
            if (chatHistoryArea != null) {
                chatHistoryArea.appendText(formatted);
            }
        });
    }

    private static String resolveLocalComputerName() {
        try {
            return InetAddress.getLocalHost().getHostName();
        } catch (UnknownHostException e) {
            String env = System.getenv("COMPUTERNAME");
            return (env != null && !env.isBlank()) ? env : "My-PC";
        }
    }

    // ------------------------------------------------------------------------------------------
    // TỰ ĐỘNG ĐỒNG BỘ THƯ MỤC CHIA SẺ (JAVA NIO WATCHSERVICE) & DRAG-AND-DROP
    // ------------------------------------------------------------------------------------------

    private void startSharedFolderRealTimeWatcher() {
        sharedFolderManager.startRealTimeWatcher((updatedLocalFiles, watchEventDescription) ->
                runOnFxThread(() -> {
                    rawFileEntries.removeIf(SharedFile::isLocal);
                    if (updatedLocalFiles != null) {
                        rawFileEntries.addAll(0, updatedLocalFiles);
                    }
                    rebuildMergedFileTable();
                    appendNetworkLog(watchEventDescription);
                    setStatus(watchEventDescription);
                })
        );
        appendNetworkLog("Đã bật Java NIO WatchService theo dõi thời gian thực thư mục: "
                + sharedFolderManager.getSharedFolderPath());
    }

    private void setupSharedTableDragAndDrop() {
        sharedFileTable.setOnDragOver(event -> {
            Dragboard db = event.getDragboard();
            if (db.hasFiles()) {
                event.acceptTransferModes(TransferMode.COPY);
            }
            event.consume();
        });

        sharedFileTable.setOnDragDropped(event -> {
            Dragboard db = event.getDragboard();
            boolean success = false;
            if (db.hasFiles()) {
                List<File> droppedFiles = new ArrayList<>(db.getFiles());
                success = true;
                handleFilesDroppedIntoSharedTable(droppedFiles);
            }
            event.setDropCompleted(success);
            event.consume();
        });
    }

    private void handleFilesDroppedIntoSharedTable(List<File> droppedFiles) {
        appendNetworkLog("Kéo thả (Drag & Drop): Đang xử lý " + droppedFiles.size()
                + " mục vào " + sharedFolderManager.getSharedFolderPath() + "...");

        Task<List<SharedFile>> copyTask = new Task<>() {
            @Override
            protected List<SharedFile> call() throws Exception {
                updateProgress(-1, 1);
                updateMessage("Trạng thái: Đang sao chép / đóng gói ZIP và băm SHA-256 cho "
                        + droppedFiles.size() + " mục...");
                int copiedCount = sharedFolderManager.copyDroppedFilesToSharedFolder(droppedFiles);
                List<SharedFile> updatedLocal = sharedFolderManager.scanAndHashSync();
                updateProgress(1.0, 1.0);
                updateMessage("Trạng thái: Đã thêm " + copiedCount
                        + " mục vào thư mục chia sẻ!");
                return updatedLocal;
            }
        };

        copyTask.setOnSucceeded(e -> {
            List<SharedFile> localFiles = copyTask.getValue();
            rawFileEntries.removeIf(SharedFile::isLocal);
            if (localFiles != null) {
                rawFileEntries.addAll(0, localFiles);
            }
            rebuildMergedFileTable();
            appendNetworkLog("Đồng bộ hoàn tất: Thư mục chia sẻ hiện có "
                    + (localFiles == null ? 0 : localFiles.size()) + " tệp.");
        });

        copyTask.setOnFailed(e -> {
            Throwable ex = copyTask.getException();
            String err = (ex != null) ? ex.getMessage() : "Lỗi I/O";
            appendNetworkLog("Lỗi khi xử lý tệp/thư mục kéo thả: " + err);
            setStatus("Lỗi sao chép/nén tệp kéo thả: " + err);
        });

        bindUiToTask(copyTask);
        Thread t = new Thread(copyTask, "p2p-drag-drop-copy-worker");
        t.setDaemon(true);
        t.start();
    }

    private void pushFileToPeer(File file, Peer targetPeer) {
        String authPin = pinFor(targetPeer);
        appendNetworkLog("Đang Push tệp \"" + file.getName() + "\" tới " + targetPeer.endpoint() + "...");

        FileSenderTask senderTask = new FileSenderTask(
                file,
                targetPeer.endpoint(),
                authPin,
                this::recordSpeedSample,
                this::recordTransferHistory,
                this::appendNetworkLog
        );

        senderTask.setOnSucceeded(e -> appendNetworkLog(
                "Đã Push thành công tệp \"" + file.getName() + "\" tới " + targetPeer.endpoint()));
        senderTask.setOnFailed(e -> {
            Throwable ex = senderTask.getException();
            String reason = (ex != null && ex.getMessage() != null) ? ex.getMessage() : "Lỗi kết nối";
            appendNetworkLog("Push tệp \"" + file.getName() + "\" thất bại: " + reason);
            if (reason.contains("PIN") || reason.contains("AUTH_FAILED")) {
                showPinAuthFailedAlert(targetPeer.endpoint(), reason);
            }
        });

        bindUiToTask(senderTask);
        Thread senderThread = new Thread(senderTask, "p2p-tcp-file-sender");
        senderThread.setDaemon(true);
        senderThread.start();
    }

    // ------------------------------------------------------------------------------------------
    // BIỂU ĐỒ TỐC ĐỘ THỜI GIAN THỰC (BOTTOM DOCK AREACHART) & BẢNG LỊCH SỬ CSV
    // ------------------------------------------------------------------------------------------

    private void initializeSpeedTelemetryChart() {
        if (speedTelemetryChart == null || speedTimeAxis == null) {
            return;
        }
        speedSeries = new XYChart.Series<>();
        speedSeries.setName("Tốc độ truyền tải (MB/s)");
        speedTelemetryChart.getData().clear();
        speedTelemetryChart.getData().add(speedSeries);

        speedSeries.getData().add(new XYChart.Data<>(0, 0.0));

        speedChartTimeline = new Timeline(new KeyFrame(Duration.seconds(1.0), event -> {
            chartElapsedSeconds++;
            double currentSpeedMBps = latestSpeedSampleMBps.getAndSet(0.0);
            double roundedSpeed = Math.round(currentSpeedMBps * 100.0) / 100.0;

            if (liveSpeedBadgeLabel != null) {
                liveSpeedBadgeLabel.setText(String.format(Locale.US, "%.2f MB/s", roundedSpeed));
            }

            speedSeries.getData().add(new XYChart.Data<>(chartElapsedSeconds, roundedSpeed));

            if (speedSeries.getData().size() > SPEED_WINDOW_SECONDS + 1) {
                speedSeries.getData().remove(0);
            }

            if (chartElapsedSeconds > SPEED_WINDOW_SECONDS) {
                speedTimeAxis.setLowerBound(chartElapsedSeconds - SPEED_WINDOW_SECONDS);
                speedTimeAxis.setUpperBound(chartElapsedSeconds);
            }
        }));
        speedChartTimeline.setCycleCount(Timeline.INDEFINITE);
        speedChartTimeline.play();
    }

    private void recordSpeedSample(double speedMBps) {
        if (speedMBps < 0) {
            return;
        }
        latestSpeedSampleMBps.accumulateAndGet(speedMBps, Math::max);
    }

    private void initializeHistoryTable() {
        if (historyTable == null) {
            return;
        }
        historyTimeColumn.setCellValueFactory(cell -> new ReadOnlyStringWrapper(cell.getValue().timestamp()));
        historyFileColumn.setCellValueFactory(cell -> new ReadOnlyStringWrapper(cell.getValue().fileName()));

        historySizeColumn.setCellValueFactory(cell -> new ReadOnlyStringWrapper(cell.getValue().formattedSize()));
        historySizeColumn.setCellFactory(col -> new TableCell<>() {
            {
                getStyleClass().add("cell-right-mono");
            }

            @Override
            protected void updateItem(String item, boolean empty) {
                super.updateItem(item, empty);
                setText(empty ? null : item);
            }
        });

        historyPeerColumn.setCellValueFactory(cell -> new ReadOnlyStringWrapper(cell.getValue().peerEndpoint()));
        historyPeerColumn.setCellFactory(col -> new TableCell<>() {
            {
                getStyleClass().add("mono-text");
            }

            @Override
            protected void updateItem(String item, boolean empty) {
                super.updateItem(item, empty);
                setText(empty ? null : item);
            }
        });

        historyDirectionColumn.setCellValueFactory(cell -> new ReadOnlyStringWrapper(cell.getValue().direction()));

        historySpeedColumn.setCellValueFactory(cell -> new ReadOnlyStringWrapper(cell.getValue().formattedSpeed()));
        historySpeedColumn.setCellFactory(col -> new TableCell<>() {
            {
                getStyleClass().add("cell-right-mono");
            }

            @Override
            protected void updateItem(String item, boolean empty) {
                super.updateItem(item, empty);
                setText(empty ? null : item);
            }
        });

        historyDurationColumn.setCellValueFactory(cell -> new ReadOnlyStringWrapper(cell.getValue().formattedDuration()));
        historyDurationColumn.setCellFactory(col -> new TableCell<>() {
            {
                getStyleClass().add("cell-right-mono");
            }

            @Override
            protected void updateItem(String item, boolean empty) {
                super.updateItem(item, empty);
                setText(empty ? null : item);
            }
        });

        historyHashStatusColumn.setCellValueFactory(cell -> new ReadOnlyStringWrapper(cell.getValue().sha256Status()));
        historyHashStatusColumn.setCellFactory(col -> new TableCell<>() {
            private final Label statusPill = new Label();

            @Override
            protected void updateItem(String status, boolean empty) {
                super.updateItem(status, empty);
                if (empty || status == null) {
                    setGraphic(null);
                    setText(null);
                } else {
                    boolean valid = status.startsWith("Hợp lệ");
                    statusPill.setText(status);
                    statusPill.getStyleClass().setAll("network-pill", valid ? "pill-online" : "pill-error");
                    setGraphic(statusPill);
                    setText(null);
                }
            }
        });

        historyTable.setPlaceholder(createCraftedPlaceholder(
                Feather.BAR_CHART_2,
                "Chưa có phiên truyền tải nào hoàn tất",
                "Các thông số tốc độ MB/s, thời gian hoàn thành (ms) và kiểm định SHA-256 sẽ tự động lưu tại đây"
        ));
        historyTable.setItems(historyList);

        if (historyCountLabel != null) {
            historyCountLabel.textProperty().bind(
                    Bindings.size(historyList).asString("(%d phiên hoàn tất)"));
        }
    }

    private void recordTransferHistory(TransferHistoryItem item) {
        if (item == null) {
            return;
        }
        runOnFxThread(() -> historyList.add(0, item));
    }

    @FXML
    private void handleExportCsv() {
        if (historyList.isEmpty()) {
            Alert alert = new Alert(Alert.AlertType.WARNING);
            alert.setTitle("Chưa có dữ liệu thống kê");
            alert.setHeaderText("Bảng lịch sử truyền tải hiện đang trống!");
            alert.setContentText("Hãy thực hiện tải hoặc gửi ít nhất 1 tệp trước khi xuất báo cáo CSV.");
            alert.showAndWait();
            return;
        }

        FileChooser chooser = new FileChooser();
        chooser.setTitle("Lưu báo cáo hiệu năng truyền tải P2P (CSV)");
        String defaultName = "P2P_Transfer_Report_"
                + LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMdd_HHmmss")) + ".csv";
        chooser.setInitialFileName(defaultName);
        chooser.getExtensionFilters().add(new FileChooser.ExtensionFilter("CSV Files (*.csv)", "*.csv"));

        Window owner = (exportCsvButton != null && exportCsvButton.getScene() != null)
                ? exportCsvButton.getScene().getWindow()
                : null;
        File targetFile = chooser.showSaveDialog(owner);
        if (targetFile == null) {
            return;
        }

        try {
            HistoryCsvExporter.export(targetFile, historyList);

            String msg = "Đã xuất báo cáo hiệu năng (" + historyList.size() + " dòng) ra tệp: "
                    + targetFile.getAbsolutePath();
            appendNetworkLog(msg);
            setStatus(msg);

            Alert info = new Alert(Alert.AlertType.INFORMATION);
            info.setTitle("Xuất báo cáo CSV thành công");
            info.setHeaderText("Đã lưu tệp báo cáo thống kê hiệu năng truyền tải!");
            info.setContentText("Đường dẫn tệp:\n" + targetFile.getAbsolutePath()
                    + "\n\nBạn có thể mở trực tiếp bằng Microsoft Excel hoặc Google Sheets để đưa vào báo cáo đồ án.");
            info.showAndWait();
        } catch (IOException e) {
            String err = "Lỗi khi xuất tệp CSV: " + e.getMessage();
            appendNetworkLog(err);
            setStatus(err);
        }
    }

    // ------------------------------------------------------------------------------------------
    // KHỞI TẠO MẠNG & CÁC SỰ KIỆN GIAO DIỆN CỐT LÕI
    // ------------------------------------------------------------------------------------------

    private void refreshHeaderIpBadges() {
        String lanIp = DiscoveryService.detectLocalLanIp();
        String radminIp = DiscoveryService.detectRadminVpnIp();

        if (lanIpPillLabel != null) {
            lanIpPillLabel.setText("LAN: " + lanIp);
        }
        if (radminIpPillLabel != null) {
            boolean radminActive = radminIp != null && radminIp.startsWith("26.");
            radminIpPillLabel.setText("Radmin: " + (radminActive ? radminIp : "OFF"));
            radminIpPillLabel.getStyleClass().setAll("network-pill", radminActive ? "pill-online" : "pill-neutral");
            radminIpPillLabel.setGraphic(icon(Feather.SHIELD, 12, radminActive ? "#10B981" : "#8B949E"));
        }
    }

    private void logDetectedPhysicalSubnets() {
        List<DiscoveryService.LanSubnetTarget> subnets = DiscoveryService.collectPhysicalLanSubnets();
        if (subnets.isEmpty()) {
            appendNetworkLog("Cảnh báo: Chưa phát hiện card mạng LAN/Radmin VPN nào đang có IPv4.");
        } else {
            for (DiscoveryService.LanSubnetTarget s : subnets) {
                String tag = s.isRadmin() ? "[RADMIN VPN WHITELIST]" : "[LAN VẬT LÝ]";
                appendNetworkLog(tag + " " + s.interfaceName()
                        + " [IP=" + s.localAddress().getHostAddress()
                        + " -> Broadcast=" + s.broadcastAddress().getHostAddress() + "]");
            }
        }
    }

    private void checkFirewallStatusAsync() {
        Thread t = new Thread(() -> {
            boolean configured = FirewallUtil.isFirewallRuleConfigured();
            runOnFxThread(() -> {
                if (configured) {
                    if (firewallConfigButton != null) {
                        firewallConfigButton.setText("Firewall: Ready");
                        firewallConfigButton.setGraphic(icon(Feather.CHECK_CIRCLE, 13, "#10B981"));
                    }
                    appendNetworkLog("Windows Firewall: Đã có sẵn Rule (profile=any) cho phép UDP 8888 & TCP 8889.");
                } else {
                    appendNetworkLog("Gợi ý: Bấm 'Firewall (1-Click)' ở thanh trên cùng để mở cổng cho Radmin VPN & LAN.");
                }
            });
        }, "p2p-firewall-checker");
        t.setDaemon(true);
        t.start();
    }

    private void startDiscovery() {
        discoveryService = new DiscoveryService(this);
        try {
            discoveryService.start();
            appendNetworkLog("UDP Discovery đã mở trên cổng " + discoveryService.getPort()
                    + " (Ưu tiên Whitelist Radmin VPN 26.x.x.x + Card LAN vật lý).");
        } catch (BindException e) {
            String msg = "Lỗi: UDP port " + discoveryService.getPort() + " đang bị chiếm!";
            setStatus(msg);
            appendNetworkLog(msg);
        } catch (IOException e) {
            String msg = "Lỗi: không khởi động được Discovery - " + e.getMessage();
            setStatus(msg);
            appendNetworkLog(msg);
        }
    }

    private void startP2PServer() {
        p2pServer = new P2PServer(
                P2PServer.DEFAULT_PORT,
                sharedFolderManager,
                receivedFile -> runOnFxThread(() -> {
                    addOrUpdateFileEntries(List.of(receivedFile), false);
                    onPushedFileReceived(receivedFile);
                }),
                this::appendNetworkLog
        );
        p2pServer.setDiscoveryService(discoveryService);
        p2pServer.setSpeedSampleCallback(this::recordSpeedSample);
        p2pServer.setHistoryCallback(this::recordTransferHistory);
        p2pServer.setChatMessageCallback(this::onIncomingChatMessage);
        p2pServer.setPushApprovalHandler(this::promptUserForPushApproval);

        boolean pinEnabled = pinEnableCheckBox != null && pinEnableCheckBox.isSelected();
        String currentPin = (myPinTextField != null) ? myPinTextField.getText() : "";
        p2pServer.updateSecurityPinConfig(pinEnabled, currentPin);

        boolean askPush = askPushConfirmCheckBox != null && askPushConfirmCheckBox.isSelected();
        p2pServer.setAskBeforeAcceptingPush(askPush);

        p2pServer.setStatusMessageCallback(msg -> {
            if (!downloadManager.isDownloading()) {
                runOnFxThread(() -> setStatus(msg));
            }
        });

        AppThreadPool.execute(p2pServer);
        appendNetworkLog("TCP Multi-Command Server lắng nghe cổng " + P2PServer.DEFAULT_PORT
                + " (PING, LIST_FILES, DOWNLOAD_FILE, DOWNLOAD_CHUNK, PUSH_FILE, CHAT_MESSAGE + AES-256).");
    }

    public void shutdown() {
        if (speedChartTimeline != null) {
            speedChartTimeline.stop();
        }
        sharedFolderManager.stopWatcher();
        AIManager.getInstance().shutdown();
        if (discoveryService != null) {
            discoveryService.stop();
        }
        if (p2pServer != null) {
            p2pServer.stopServer();
        }
        AppThreadPool.shutdownAll();
    }

    // ------------------------------------------------------------------------------------------
    // PHASE 3: PRE-DOWNLOAD 8KB AI PREVIEW, AI NETWORK DIAGNOSTICS & PROVIDER CONFIG
    // ------------------------------------------------------------------------------------------

    private void refreshAiProviderPill() {
        if (aiProviderPillButton == null) {
            return;
        }
        String badgeText = AIManager.getInstance().getActiveProviderBadgeText();
        aiProviderPillButton.setText(badgeText);
        boolean cloudActive = AIManager.getInstance().getGeminiService().isAvailable();
        aiProviderPillButton.getStyleClass().setAll("network-pill", cloudActive ? "pill-online" : "pill-sync");
        aiProviderPillButton.setGraphic(icon(Feather.CPU, 12, cloudActive ? "#10B981" : "#3B82F6"));
    }

    /**
     * Cho phép người dùng bấm vào Pill {@code AI: ...} trên thanh Header để cấu hình nhanh
     * {@code GEMINI_API_KEY} (hoặc để trống để chạy 100% Offline qua Ollama / Local Heuristic).
     */
    @FXML
    private void handleConfigureAiProvider() {
        AIManager ai = AIManager.getInstance();
        String currentKey = ai.getGeminiService().getApiKey();
        boolean hasKey = currentKey != null && !currentKey.isBlank();

        javafx.scene.control.Dialog<ButtonType> dialog = new javafx.scene.control.Dialog<>();
        dialog.setTitle("Cấu hình Động cơ Trí tuệ Nhân tạo (AI Strategy Config)");
        dialog.setHeaderText("Đang hoạt động: " + ai.getActiveProviderBadgeText()
                + " | Model: " + ai.getGeminiService().getModelName()
                + " | Cache SHA-256: " + ai.getCacheStore().size() + " tệp");
        dialog.getDialogPane().getButtonTypes().addAll(ButtonType.OK, ButtonType.CANCEL);

        javafx.scene.control.PasswordField keyField = new javafx.scene.control.PasswordField();
        keyField.setPromptText(hasKey ? "Đã lưu key - để trống để giữ nguyên" : "Dán Gemini API Key vào đây");
        TextField modelField = new TextField(ai.getGeminiService().getModelName());
        CheckBox allowCloudBox = new CheckBox("Cho phép gửi tên tệp + trích đoạn nội dung (tệp không nhạy cảm) lên Google Gemini");
        allowCloudBox.setSelected(ai.isAllowCloudAi() || !hasKey);
        CheckBox clearKeyBox = new CheckBox("Xóa key đã lưu (quay về Ollama / Heuristic ngoại tuyến)");
        clearKeyBox.setDisable(!hasKey);
        Label hint = new Label("Lấy key miễn phí tại aistudio.google.com/apikey. Nếu báo lỗi 404 / \"model not found\", "
                + "hãy đổi tên model sang bản mới (xem ai.google.dev/gemini-api/docs/models).");
        hint.setWrapText(true);
        hint.setMaxWidth(520);

        javafx.scene.layout.GridPane grid = new javafx.scene.layout.GridPane();
        grid.setHgap(10);
        grid.setVgap(10);
        grid.add(new Label("Gemini API Key:"), 0, 0);
        grid.add(keyField, 1, 0);
        grid.add(new Label("Tên model:"), 0, 1);
        grid.add(modelField, 1, 1);
        grid.add(allowCloudBox, 0, 2, 2, 1);
        grid.add(clearKeyBox, 0, 3, 2, 1);
        grid.add(hint, 0, 4, 2, 1);
        keyField.setPrefWidth(360);
        modelField.setPrefWidth(360);
        dialog.getDialogPane().setContent(grid);

        Optional<ButtonType> result = dialog.showAndWait();
        if (result.isEmpty() || result.get() != ButtonType.OK) {
            return;
        }

        String typedKey = keyField.getText() == null ? "" : keyField.getText().trim();
        String newKey = clearKeyBox.isSelected() ? "" : (typedKey.isEmpty() ? (hasKey ? currentKey : "") : typedKey);
        String modelName = modelField.getText() == null ? "" : modelField.getText().trim();
        boolean allowCloud = allowCloudBox.isSelected() && !newKey.isEmpty();

        ai.configureGemini(newKey, modelName.isEmpty() ? GeminiAIService.DEFAULT_MODEL : modelName, allowCloud);
        refreshAiProviderPill();
        String activeMode = ai.getActiveProviderBadgeText();
        appendNetworkLog("Đã cập nhật chiến lược AI -> " + activeMode);
        setStatus("Đã chuyển chế độ AI sang: " + activeMode);

        if (allowCloud) {
            testGeminiConnectionAsync();
        } else if (!newKey.isEmpty()) {
            appendNetworkLog("[GEMINI] Đã lưu key nhưng chưa bật 'Cho phép gửi lên Google Gemini' nên chưa được sử dụng.");
        }
    }

    /** Gọi thử Gemini ngay sau khi cấu hình để báo rõ thành công hay lỗi gì (sai key, model bị tắt, hết hạn mức...). */
    private void testGeminiConnectionAsync() {
        GeminiAIService gemini = AIManager.getInstance().getGeminiService();
        String modelName = gemini.getModelName();
        appendNetworkLog("[GEMINI] Đang kiểm tra kết nối tới model " + modelName + "...");
        AppThreadPool.execute(() -> {
            String error = gemini.testConnection();
            runOnFxThread(() -> {
                refreshAiProviderPill();
                if (error.isEmpty()) {
                    appendNetworkLog("[GEMINI] Kết nối thành công với model " + modelName + ".");
                    setStatus("Gemini hoạt động bình thường (" + modelName + ").");
                    return;
                }
                appendNetworkLog("[GEMINI] LỖI: " + error);
                setStatus("Gemini lỗi: " + error);
                Alert alert = new Alert(Alert.AlertType.ERROR);
                alert.setTitle("Không dùng được Gemini");
                alert.setHeaderText("Gọi thử model " + modelName + " thất bại");
                alert.setContentText(error + "\n\nGợi ý:\n"
                        + "• HTTP 404: model đã bị Google ngừng - đổi tên model trong hộp thoại cấu hình AI.\n"
                        + "• HTTP 400/401/403: key sai, bị thu hồi hoặc chưa được cấp quyền Gemini API.\n"
                        + "• HTTP 429: hết hạn mức miễn phí - chờ hoặc bật thanh toán trong Google AI Studio.\n"
                        + "• Lỗi kết nối/timeout: kiểm tra Internet hoặc tường lửa.");
                alert.show();
            });
        });
    }

    /**
     * Tính năng 2 (Phase 3): <b>Tóm tắt tệp trước khi tải chỉ với 8 KB (Pre-download AI Preview)</b>.
     * Chỉ tải đúng 8 KB đầu tiên từ Peer qua lệnh {@code DOWNLOAD_CHUNK} ({@code offset=0, length=8192})
     * để trích xuất nội dung và phân tích bằng AI, tiết kiệm 99,99% băng thông trước khi tải file nặng.
     */
    @FXML
    private void handleAiPreviewSelectedFile() {
        SharedFile selectedFile = sharedFileTable.getSelectionModel().getSelectedItem();
        if (selectedFile == null) {
            Alert alert = new Alert(Alert.AlertType.WARNING);
            alert.setTitle("Chưa chọn tệp để xem trước");
            alert.setHeaderText("Vui lòng chọn một tệp trong bảng danh sách ở giữa!");
            alert.setContentText("Hãy bấm chọn một tệp trước khi bấm \"Tóm tắt AI (8KB)\".");
            alert.showAndWait();
            return;
        }

        if (aiPreviewFileButton != null) {
            aiPreviewFileButton.setDisable(true);
        }
        String targetEndpoint = selectedFile.resolvedTargetIps().get(0);
        appendNetworkLog("[AI PREVIEW 8KB] Đang trích xuất 8 KB đầu tiên của \""
                + selectedFile.fileName() + "\" từ " + (selectedFile.isLocal() ? "máy cục bộ" : targetEndpoint) + "...");

        Task<String> previewTask = new Task<>() {
            @Override
            protected String call() throws Exception {
                updateProgress(-1, 1);
                updateMessage("Trạng thái: Đang lấy 8 KB đầu tiên của \"" + selectedFile.fileName() + "\" để tóm tắt AI...");

                String snippet;
                if (selectedFile.isLocal()) {
                    File localFile = sharedFolderManager.resolveSharedFileOnDisk(selectedFile.fileName());
                    snippet = FileContentExtractor.extractSnippet(localFile);
                } else {
                    snippet = P2PServer.requestPreviewSnippetFromPeer(
                            targetEndpoint,
                            selectedFile.fileName(),
                            pinForEndpoint(targetEndpoint),
                            8 * 1024
                    );
                }

                String aiReport = AIManager.getInstance().generatePreDownloadPreviewAsync(
                        selectedFile.fileName(),
                        selectedFile.fileSize(),
                        selectedFile.aiTags(),
                        snippet
                ).get(10, TimeUnit.SECONDS);

                updateProgress(1.0, 1.0);
                updateMessage("Trạng thái: Đã hoàn tất tóm tắt AI (8KB Preview) cho \"" + selectedFile.fileName() + "\"");
                return aiReport;
            }
        };

        previewTask.setOnSucceeded(e -> {
            if (aiPreviewFileButton != null) {
                aiPreviewFileButton.setDisable(false);
            }
            String report = previewTask.getValue();
            appendNetworkLog("[AI PREVIEW 8KB] Hoàn tất phân tích trước khi tải cho \"" + selectedFile.fileName() + "\".");

            Alert dialog = new Alert(Alert.AlertType.CONFIRMATION);
            dialog.setTitle("Tóm tắt Tệp Trước Khi Tải — Pre-download 8KB AI Preview");
            dialog.setHeaderText(selectedFile.fileName() + " (" + selectedFile.formattedSize()
                    + ") — Nguồn: " + selectedFile.ownerDisplay());

            TextArea reportArea = new TextArea(report);
            reportArea.setEditable(false);
            reportArea.setWrapText(true);
            reportArea.setPrefWidth(620);
            reportArea.setPrefHeight(290);
            reportArea.getStyleClass().add("telemetry-log-area");
            dialog.getDialogPane().setContent(reportArea);

            ButtonType downloadNowBtn = new ButtonType("Tải toàn bộ tệp ngay");
            ButtonType closeBtn = new ButtonType("Đóng");
            dialog.getButtonTypes().setAll(downloadNowBtn, closeBtn);

            Optional<ButtonType> choice = dialog.showAndWait();
            if (choice.isPresent() && choice.get() == downloadNowBtn) {
                handleDownloadSelectedFile();
            }
        });

        previewTask.setOnFailed(e -> {
            if (aiPreviewFileButton != null) {
                aiPreviewFileButton.setDisable(false);
            }
            Throwable ex = previewTask.getException();
            String err = (ex != null && ex.getMessage() != null) ? ex.getMessage() : "Không lấy được chunk 8KB";
            appendNetworkLog("[AI PREVIEW LỖI] " + err);
            setStatus("Lỗi xem trước 8KB: " + err);
        });

        bindUiToTask(previewTask);
        Thread t = new Thread(previewTask, "p2p-ai-8kb-preview-worker");
        t.setDaemon(true);
        t.start();
    }

    /**
     * Tính năng 3 (Phase 3): <b>Chẩn đoán Lỗi Mạng &amp; Tối ưu Băng thông Thông minh (AI Network Diagnostics)</b>.
     * Đọc trực tiếp log lỗi thực tế, trạng thái Firewall, danh sách Subnet, độ trễ Ping RTT và cấu hình QoS
     * để giải thích nguyên nhân gốc rễ và đề xuất cách khắc phục bằng tiếng Việt.
     */
    @FXML
    private void handleAiDiagnoseNetwork() {
        if (aiDiagnoseNetworkButton != null) {
            aiDiagnoseNetworkButton.setDisable(true);
        }

        String rawLogs = (networkLogArea != null && networkLogArea.getText() != null)
                ? networkLogArea.getText()
                : "";
        String[] allLines = rawLogs.split("\r?\n");
        int startLine = Math.max(0, allLines.length - 25);
        StringBuilder recentLogs = new StringBuilder();
        for (int i = startLine; i < allLines.length; i++) {
            recentLogs.append(allLines[i]).append("\n");
        }

        StringBuilder peerLatencySummary = new StringBuilder();
        for (Peer p : peerList) {
            if (!peerLatencySummary.isEmpty()) {
                peerLatencySummary.append(", ");
            }
            peerLatencySummary.append(p.hostName()).append("@").append(p.endpoint())
                    .append("[RTT=").append(p.latencyMs() >= 0 ? (p.latencyMs() + "ms") : "N/A").append("]");
        }

        StringBuilder historySummary = new StringBuilder();
        int histLimit = Math.min(5, historyList.size());
        for (int i = 0; i < histLimit; i++) {
            TransferHistoryItem item = historyList.get(i);
            historySummary.append(item.fileName()).append(" (").append(item.formattedSpeed())
                    .append(", ").append(item.sha256Status()).append("); ");
        }

        int peersCountSnapshot = peerList.size();
        long qosBytesPerSec = BandwidthLimiter.getInstance().getMaxBytesPerSecond();

        Task<String> diagTask = new Task<>() {
            @Override
            protected String call() throws Exception {
                updateProgress(-1, 1);
                updateMessage("Trạng thái: Đang thu thập thông số Firewall, RTT, QoS và phân tích log mạng bằng AI...");

                boolean fwOk = FirewallUtil.isFirewallRuleConfigured();
                List<DiscoveryService.LanSubnetTarget> subnets = DiscoveryService.collectPhysicalLanSubnets();
                StringBuilder subnetStr = new StringBuilder();
                for (DiscoveryService.LanSubnetTarget s : subnets) {
                    subnetStr.append(s.interfaceName()).append("(").append(s.localAddress().getHostAddress()).append(") ");
                }

                NetworkDiagnosticContext ctx = new NetworkDiagnosticContext(
                        recentLogs.toString(),
                        subnetStr.toString().trim(),
                        fwOk,
                        peersCountSnapshot,
                        peerLatencySummary.toString(),
                        qosBytesPerSec,
                        historySummary.toString()
                );

                String diagnosis = AIManager.getInstance().diagnoseNetworkIssueAsync(ctx).get(10, TimeUnit.SECONDS);
                updateProgress(1.0, 1.0);
                updateMessage("Trạng thái: Hoàn tất chẩn đoán mạng thông minh (AI Network Diagnostics).");
                return diagnosis;
            }
        };

        diagTask.setOnSucceeded(e -> {
            if (aiDiagnoseNetworkButton != null) {
                aiDiagnoseNetworkButton.setDisable(false);
            }
            String report = diagTask.getValue();
            appendNetworkLog("\n" + report);

            Alert dialog = new Alert(Alert.AlertType.INFORMATION);
            dialog.setTitle("Báo cáo Chẩn đoán Mạng & Tối ưu Băng thông (AI Network Diagnostics)");
            dialog.setHeaderText("Phân tích tự động từ Telemetry Log, Windows Firewall & Ping RTT ("
                    + AIManager.getInstance().getActiveProviderBadgeText() + ")");

            TextArea area = new TextArea(report);
            area.setEditable(false);
            area.setWrapText(true);
            area.setPrefWidth(620);
            area.setPrefHeight(280);
            area.getStyleClass().add("telemetry-log-area");
            dialog.getDialogPane().setContent(area);
            dialog.showAndWait();
        });

        diagTask.setOnFailed(e -> {
            if (aiDiagnoseNetworkButton != null) {
                aiDiagnoseNetworkButton.setDisable(false);
            }
            setStatus("Lỗi khi chạy chẩn đoán mạng AI.");
        });

        bindUiToTask(diagTask);
        Thread t = new Thread(diagTask, "p2p-ai-network-diagnostics");
        t.setDaemon(true);
        t.start();
    }

    @Override
    public void onPeerDiscovered(Peer peer) {
        runOnFxThread(() -> {
            Peer previouslySelected = peerListView.getSelectionModel().getSelectedItem();
            int index = indexOfPeer(peer);
            if (index >= 0) {
                peerList.set(index, peer);
            } else {
                peerList.add(peer);
                appendNetworkLog("Phát hiện Peer mới: " + peer);
            }

            if (previouslySelected != null && previouslySelected.isSamePeer(peer)) {
                peerListView.getSelectionModel().select(peer);
                if (chatTargetPeerComboBox != null) {
                    chatTargetPeerComboBox.setValue(peer);
                }
            } else if (previouslySelected == null && !peerList.isEmpty()) {
                Peer first = peerList.get(0);
                peerListView.getSelectionModel().select(first);
                if (chatTargetPeerComboBox != null) {
                    chatTargetPeerComboBox.setValue(first);
                }
            }
            fetchFilesFromPeersAsync(List.of(peer));
        });
    }

    @Override
    public void onPeerLost(Peer peer) {
        runOnFxThread(() -> {
            peerList.removeIf(p -> p.isSamePeer(peer));
            rawFileEntries.removeIf(f ->
                    f.ownerIp().equalsIgnoreCase(peer.ipAddress())
                            || f.ownerIp().equalsIgnoreCase(peer.endpoint()));
            rebuildMergedFileTable();
            appendNetworkLog("Peer đã offline: " + peer);
        });
    }

    @Override
    public void onDiscoveryError(String message, Throwable cause) {
        runOnFxThread(() -> {
            setStatus("Lỗi mạng: " + message);
            appendNetworkLog("Cảnh báo mạng: " + message);
        });
    }

    @FXML
    private void handleConfigureFirewall() {
        if (firewallConfigButton != null) {
            firewallConfigButton.setDisable(true);
        }
        appendNetworkLog("Đang yêu cầu quyền Administrator (UAC) để mở cổng UDP 8888 & TCP 8889 (profile=any)...");
        setStatus("Vui lòng bấm 'Yes' trên hộp thoại UAC của Windows để mở cổng mạng...");

        Task<Boolean> fwTask = new Task<>() {
            @Override
            protected Boolean call() {
                return FirewallUtil.configureFirewallRulesWithUac(
                        DiscoveryService.DEFAULT_PORT,
                        P2PServer.DEFAULT_PORT
                );
            }
        };

        fwTask.setOnSucceeded(e -> {
            if (firewallConfigButton != null) {
                firewallConfigButton.setDisable(false);
            }
            boolean ok = Boolean.TRUE.equals(fwTask.getValue());
            if (ok) {
                if (firewallConfigButton != null) {
                    firewallConfigButton.setText("Firewall: Ready");
                    firewallConfigButton.setGraphic(icon(Feather.CHECK_CIRCLE, 13, "#10B981"));
                }
                String msg = "Đã thêm Rule Inbound & Outbound (profile=any) vào Windows Firewall!";
                setStatus(msg);
                appendNetworkLog(msg);

                Alert alert = new Alert(Alert.AlertType.INFORMATION);
                alert.setTitle("Cấu hình Windows Firewall thành công");
                alert.setHeaderText("Đã mở cổng UDP 8888 & TCP 8889 cho cả mạng LAN và Radmin VPN!");
                alert.setContentText("Rule đã được áp dụng với profile=any (Private, Public, Domain).");
                alert.showAndWait();
            } else {
                String msg = "Chưa thể thêm Rule Firewall (bạn đã hủy hộp thoại UAC hoặc không có quyền Admin).";
                setStatus(msg);
                appendNetworkLog(msg);
            }
        });

        fwTask.setOnFailed(e -> {
            if (firewallConfigButton != null) {
                firewallConfigButton.setDisable(false);
            }
            setStatus("Lỗi khi cấu hình Firewall.");
        });

        Thread t = new Thread(fwTask, "p2p-firewall-uac-config");
        t.setDaemon(true);
        t.start();
    }

    @FXML
    private void handleDeepScanLan() {
        refreshHeaderIpBadges();
        if (discoveryService == null) {
            return;
        }
        if (deepScanButton != null) {
            deepScanButton.setDisable(true);
            deepScanButton.setText("Đang quét...");
        }

        Task<List<Peer>> scanTask = new Task<>() {
            @Override
            protected List<Peer> call() {
                updateProgress(-1, 1);
                updateMessage("Trạng thái: Đang quét sâu toàn bộ lớp mạng LAN / Radmin (50 luồng TCP, đo RTT ms)...");
                List<Peer> found = discoveryService.scanSubnetActiveTcp(
                        P2PServer.DEFAULT_PORT,
                        MainController.this::appendNetworkLog
                );
                updateProgress(1.0, 1.0);
                updateMessage("Trạng thái: Quét sâu hoàn tất — phát hiện "
                        + found.size() + " Peer đang mở cổng TCP " + P2PServer.DEFAULT_PORT + ".");
                return found;
            }
        };

        scanTask.setOnSucceeded(e -> {
            if (deepScanButton != null) {
                deepScanButton.setDisable(false);
                deepScanButton.setText("Quét LAN");
            }
            List<Peer> foundPeers = scanTask.getValue();
            appendNetworkLog("Quét sâu TCP hoàn tất: tìm thấy "
                    + (foundPeers == null ? 0 : foundPeers.size()) + " Peer hoạt động.");
            if (foundPeers != null && !foundPeers.isEmpty()) {
                fetchFilesFromPeersAsync(foundPeers);
            }
        });

        scanTask.setOnFailed(e -> {
            if (deepScanButton != null) {
                deepScanButton.setDisable(false);
                deepScanButton.setText("Quét LAN");
            }
            setStatus("Lỗi khi quét sâu mạng LAN.");
        });

        bindUiToTask(scanTask);
        Thread t = new Thread(scanTask, "p2p-deep-subnet-scan");
        t.setDaemon(true);
        t.start();
    }

    @FXML
    private void handleToggleTheme() {
        boolean isDark = MainApplication.toggleTheme();
        updateThemeButtonGraphic(isDark);
        appendNetworkLog("Đã chuyển đổi chế độ giao diện sang: " + (isDark ? "Primer Dark (Surface #0D1117)" : "Primer Light (Surface #F8FAFC)"));
    }

    @FXML
    private void handleChooseSharedFolder() {
        DirectoryChooser chooser = new DirectoryChooser();
        chooser.setTitle("Chọn thư mục chia sẻ (Shared Folder)");
        File currentDir = sharedFolderManager.getSharedFolderPath().toFile();
        if (currentDir.exists() && currentDir.isDirectory()) {
            chooser.setInitialDirectory(currentDir);
        }

        Window owner = chooseSharedFolderButton.getScene().getWindow();
        File selectedDir = chooser.showDialog(owner);
        if (selectedDir == null) {
            return;
        }

        sharedFolderManager.setSharedFolder(selectedDir);
        updateSharedFolderLabel();
        appendNetworkLog("Đã đổi thư mục chia sẻ sang: " + selectedDir.getAbsolutePath()
                + " (WatchService đã tự động chuyển sang thư mục mới)");
        scanLocalSharedFolderAsync();
    }

    @FXML
    private void handleRefreshFiles() {
        refreshHeaderIpBadges();
        List<Peer> snapshotPeers = new ArrayList<>(peerList);
        appendNetworkLog("Đang làm mới danh sách tệp từ thư mục chia sẻ và " + snapshotPeers.size() + " Peer...");

        Task<List<SharedFile>> refreshTask = new Task<>() {
            @Override
            protected List<SharedFile> call() {
                updateProgress(-1, 1);
                updateMessage("Trạng thái: Đang quét thư mục chia sẻ và truy vấn "
                        + snapshotPeers.size() + " Peer...");

                List<SharedFile> combined = new ArrayList<>(sharedFolderManager.scanAndHashSync());
                int queried = 0;
                for (Peer peer : snapshotPeers) {
                    if (isCancelled()) {
                        break;
                    }
                    queried++;
                    updateMessage("Trạng thái: Đang gửi LIST_FILES tới " + peer + " ("
                            + queried + "/" + snapshotPeers.size() + ")...");
                    try {
                        combined.addAll(P2PServer.requestFileListFromPeer(peer, pinFor(peer)));
                    } catch (IOException ignored) {
                    }
                }

                updateProgress(1.0, 1.0);
                updateMessage("Trạng thái: Đã làm mới danh sách (" + combined.size()
                        + " mục từ máy bạn và " + snapshotPeers.size() + " Peer)");
                return combined;
            }
        };

        refreshTask.setOnSucceeded(event -> {
            List<SharedFile> files = refreshTask.getValue();
            if (files != null) {
                addOrUpdateFileEntries(files, true);
                appendNetworkLog("Làm mới hoàn tất: tổng hợp được " + masterFileList.size() + " tệp duy nhất.");
            }
        });

        bindUiToTask(refreshTask);
        AppThreadPool.execute(refreshTask);
    }

    private File lastSaveDirectory = new File(P2PServer.DOWNLOADS_DIR_NAME);

    // --- PIN theo từng peer, huy hiệu chưa đọc, mở thư mục nhận tệp ---
    private final PeerPinStore peerPinStore = new PeerPinStore();
    private Button currentNavButton;
    private final Map<Button, Integer> navBadgeCounts = new LinkedHashMap<>();
    private final Map<Button, String> navBaseText = new LinkedHashMap<>();
    private File revealFile;
    private File lastDownloadDestination;

    @FXML
    private Button openLastFolderButton;

    @FXML
    private void handleDownloadSelectedFile() {
        SharedFile selectedFile = sharedFileTable.getSelectionModel().getSelectedItem();
        if (selectedFile == null) {
            Alert alert = new Alert(Alert.AlertType.WARNING);
            alert.setTitle("Chưa chọn tệp để tải");
            alert.setHeaderText("Vui lòng bấm nút \"Tải xuống\" trên hàng của tệp bạn muốn tải!");
            alert.showAndWait();
            return;
        }
        downloadFileWithSaveDialog(selectedFile);
    }

    private void downloadFileWithSaveDialog(SharedFile selectedFile) {
        if (selectedFile == null) {
            return;
        }
        FileChooser saver = new FileChooser();
        saver.setTitle("Chọn vị trí lưu tệp \"" + selectedFile.fileName() + "\"");
        saver.setInitialFileName(selectedFile.fileName());
        saver.getExtensionFilters().add(new FileChooser.ExtensionFilter("Tất cả tệp", "*.*"));

        try {
            if (lastSaveDirectory != null) {
                if (!lastSaveDirectory.exists()) {
                    lastSaveDirectory.mkdirs();
                }
                if (lastSaveDirectory.exists() && lastSaveDirectory.isDirectory()) {
                    saver.setInitialDirectory(lastSaveDirectory);
                }
            }
        } catch (Exception ignored) {
        }

        Window owner = (sharedFileTable != null && sharedFileTable.getScene() != null)
                ? sharedFileTable.getScene().getWindow()
                : null;
        File destinationFile = saver.showSaveDialog(owner);
        if (destinationFile == null) {
            return;
        }
        if (destinationFile.getParentFile() != null) {
            lastSaveDirectory = destinationFile.getParentFile();
        }

        Task<DownloadResult> downloadTask = downloadManager.startDownload(selectedFile, destinationFile);
        if (downloadTask != null) {
            attachDownloadAuthFailureAlert(downloadTask, selectedFile.ownerDisplay());
            lastDownloadDestination = destinationFile;
            trackDownloadCompletion(downloadTask, destinationFile);
            bindUiToTask(downloadTask);
        }
    }

    @FXML
    private void handleSendFileOrFolder(ActionEvent event) {
        MenuItem sendFileItem = new MenuItem("Gửi Tệp đơn lẻ...");
        sendFileItem.setGraphic(icon(Feather.FILE, 13, "#059669"));
        sendFileItem.setOnAction(e -> handleChooseFile());

        MenuItem sendFolderItem = new MenuItem("Gửi cả Thư mục (Tự động nén ZIP)...");
        sendFolderItem.setGraphic(icon(Feather.FOLDER_PLUS, 13, "#D97706"));
        sendFolderItem.setOnAction(e -> handlePushDirectory());

        ContextMenu menu = new ContextMenu(sendFileItem, sendFolderItem);
        if (event != null && event.getSource() instanceof Node sourceNode) {
            menu.show(sourceNode, Side.BOTTOM, 0, 4);
        } else if (chooseFileButton != null) {
            menu.show(chooseFileButton, Side.BOTTOM, 0, 4);
        }
    }

    @FXML
    private void handlePauseDownload() {
        boolean paused = downloadManager.pauseCurrentDownload();
        if (!paused) {
            setStatus("Không có tác vụ tải nào đang chạy để tạm dừng.");
        }
    }

    @FXML
    private void handleResumeDownload() {
        Task<DownloadResult> resumedTask = downloadManager.resumeCurrentDownload();
        if (resumedTask != null) {
            attachDownloadAuthFailureAlert(resumedTask, "Peer");
            trackDownloadCompletion(resumedTask, lastDownloadDestination);
            bindUiToTask(resumedTask);
        } else {
            setStatus("Không có phiên tải gián đoạn nào (.part) để tiếp tục.");
        }
    }

    @FXML
    private void handleCancelDownload() {
        downloadManager.cancelCurrentDownload();
        transferProgressBar.progressProperty().unbind();
        transferProgressBar.setProgress(0.0);
        setBottomProcessControlsVisible(false, false, false);
        setStatus("Đã hủy tải và xóa tệp tạm (.part).");
    }

    @FXML
    private void handleChooseFile() {
        Peer selectedPeer = peerListView.getSelectionModel().getSelectedItem();
        if (selectedPeer == null) {
            Alert alert = new Alert(Alert.AlertType.WARNING);
            alert.setTitle("Chưa chọn máy nhận (Peer)");
            alert.setHeaderText("Vui lòng chọn một thiết bị Peer ở Radar bên trái!");
            alert.setContentText("Bạn cũng có thể kéo thả tệp hoặc cả thư mục trực tiếp vào thẻ Peer ở cột bên trái.");
            alert.showAndWait();
            return;
        }

        FileChooser fileChooser = new FileChooser();
        fileChooser.setTitle("Chọn tệp để gửi tới " + selectedPeer.hostName());
        fileChooser.getExtensionFilters().add(new FileChooser.ExtensionFilter("Tất cả tệp", "*.*"));

        Window owner = chooseFileButton.getScene().getWindow();
        File selectedFile = fileChooser.showOpenDialog(owner);
        if (selectedFile == null) {
            return;
        }

        pushFileToPeer(selectedFile, selectedPeer);
    }

    @FXML
    private void onChooseFileClicked() {
        handleChooseFile();
    }

    private void attachDownloadAuthFailureAlert(Task<DownloadResult> task, String endpointLabel) {
        if (task == null) {
            return;
        }
        task.valueProperty().addListener((obs, oldVal, newVal) -> {
            if (newVal == DownloadResult.AUTH_FAILED) {
                Platform.runLater(() -> showPinAuthFailedAlert(endpointLabel, "Mã PIN xác thực không chính xác hoặc đã bị từ chối/khóa IP."));
            }
        });
        task.exceptionProperty().addListener((obs, oldEx, newEx) -> {
            if (newEx != null && newEx.getMessage() != null
                    && (newEx.getMessage().contains("AUTH_FAILED") || newEx.getMessage().contains("PIN"))) {
                Platform.runLater(() -> showPinAuthFailedAlert(endpointLabel, newEx.getMessage()));
            }
        });
    }

    private void showPinAuthFailedAlert(String endpoint, String detailMessage) {
        // Hỏi thẳng PIN của thiết bị bị từ chối (ưu tiên nguồn chưa có PIN riêng khi tải đa nguồn)
        List<String> endpoints = downloadManager.getLastTargetEndpoints();
        String target = endpoint;
        if (!endpoints.isEmpty()) {
            target = endpoints.get(0);
            for (String candidate : endpoints) {
                if (peerPinStore.find(candidate).isEmpty()) {
                    target = candidate;
                    break;
                }
            }
        }
        Optional<String> pin = showPinPromptDialog(endpoint, target, detailMessage);
        if (pin.isPresent()) {
            setStatus("Đã lưu PIN cho " + target + ". Hãy bấm 'Tiếp tục' hoặc tải lại tệp để thử lại.");
        }
    }

    private void scanLocalSharedFolderAsync() {
        Task<List<SharedFile>> scanTask = sharedFolderManager.createScanTask();
        scanTask.setOnSucceeded(e -> {
            List<SharedFile> localFiles = scanTask.getValue();
            rawFileEntries.removeIf(SharedFile::isLocal);
            if (localFiles != null) {
                rawFileEntries.addAll(0, localFiles);
                appendNetworkLog("Đã băm SHA-256 xong " + localFiles.size()
                        + " tệp trong thư mục chia sẻ cục bộ.");
            }
            rebuildMergedFileTable();
        });
        bindUiToTask(scanTask);
        AppThreadPool.execute(scanTask);
    }

    private void fetchFilesFromPeersAsync(List<Peer> peersToQuery) {
        if (peersToQuery == null || peersToQuery.isEmpty()) {
            return;
        }
        List<Peer> pinFailedPeers = new CopyOnWriteArrayList<>();
        Task<List<SharedFile>> listTask = new Task<>() {
            @Override
            protected List<SharedFile> call() {
                List<SharedFile> fetched = new ArrayList<>();
                for (Peer peer : peersToQuery) {
                    try {
                        fetched.addAll(P2PServer.requestFileListFromPeer(peer, pinFor(peer)));
                    } catch (IOException ex) {
                        if (isPinProblem(ex.getMessage())) {
                            pinFailedPeers.add(peer);
                        }
                    }
                }
                return fetched;
            }
        };

        listTask.setOnSucceeded(e -> {
            promptPinForFailedPeers(pinFailedPeers);
            List<SharedFile> remoteFiles = listTask.getValue();
            if (remoteFiles != null && !remoteFiles.isEmpty()) {
                for (Peer p : peersToQuery) {
                    rawFileEntries.removeIf(f ->
                            f.ownerIp().equalsIgnoreCase(p.ipAddress())
                                    || f.ownerIp().equalsIgnoreCase(p.endpoint()));
                }
                addOrUpdateFileEntries(remoteFiles, false);
                appendNetworkLog("Nhận danh sách " + remoteFiles.size()
                        + " tệp từ Peer " + peersToQuery.get(0));
            }
        });

        AppThreadPool.execute(listTask);
    }

    private void addOrUpdateFileEntries(List<SharedFile> incomingFiles, boolean replaceAll) {
        if (replaceAll) {
            rawFileEntries.clear();
        }
        for (SharedFile incoming : incomingFiles) {
            rawFileEntries.removeIf(existing ->
                    existing.ownerIp().equalsIgnoreCase(incoming.ownerIp())
                            && existing.fileName().equals(incoming.fileName()));
            rawFileEntries.add(incoming);
        }
        rebuildMergedFileTable();
    }

    private void rebuildMergedFileTable() {
        Map<String, SharedFile> mergedBySha256 = new LinkedHashMap<>();
        for (SharedFile entry : rawFileEntries) {
            String key = entry.sha256Hash().toLowerCase(Locale.ROOT);
            SharedFile existing = mergedBySha256.get(key);
            if (existing == null) {
                mergedBySha256.put(key, entry);
            } else {
                mergedBySha256.put(key, existing.mergeWith(entry));
            }
        }
        masterFileList.setAll(mergedBySha256.values());
    }

    public void appendNetworkLog(String eventMessage) {
        String timestamp = LocalTime.now().format(TIME_FORMATTER);
        String line = "[" + timestamp + "] " + eventMessage + "\n";
        runOnFxThread(() -> {
            if (networkLogArea != null) {
                networkLogArea.appendText(line);
            }
        });
    }

    private void updateSharedFolderLabel() {
        if (sharedFolderLabel != null) {
            sharedFolderLabel.setText("Shared: " + sharedFolderManager.getSharedFolderPath().getFileName()
                    + " (NIO WatchService Active)");
        }
    }

    private Task<?> activeBoundTask;

    private void setNodeVisible(Node node, boolean visible) {
        if (node != null) {
            node.setVisible(visible);
            node.setManaged(visible);
        }
    }

    private void setBottomProcessControlsVisible(boolean barVisible, boolean isDownloadRunning, boolean isDownloadPaused) {
        setNodeVisible(bottomProcessControlsBox, barVisible);
        if (barVisible) {
            setNodeVisible(pauseButton, isDownloadRunning);
            setNodeVisible(resumeButton, isDownloadPaused);
            setNodeVisible(cancelButton, isDownloadRunning || isDownloadPaused);
            setNodeVisible(miniOpenTelemetryButton, true);
        } else {
            setNodeVisible(pauseButton, false);
            setNodeVisible(resumeButton, false);
            setNodeVisible(cancelButton, false);
            setNodeVisible(miniOpenTelemetryButton, false);
        }
    }

    private void applyBottomControlsForTask(Task<?> task, Worker.State state) {
        if (activeBoundTask != task) {
            return;
        }
        boolean isDownloadTask = (task instanceof com.nhannv.p2p.network.ResumableDownloadTask)
                || (task instanceof com.nhannv.p2p.network.SwarmDownloadTask);

        if (state == Worker.State.READY
                || state == Worker.State.SCHEDULED
                || state == Worker.State.RUNNING) {
            setBottomProcessControlsVisible(true, isDownloadTask, false);
            return;
        }

        if (state == Worker.State.SUCCEEDED) {
            Object result = null;
            try {
                result = task.getValue();
            } catch (Exception ignored) {
            }
            if (result == DownloadResult.PAUSED) {
                setBottomProcessControlsVisible(true, false, true);
                return;
            }
        }

        // Task kết thúc (COMPLETED / FAILED / CANCELLED / non-download done) -> ẩn toàn bộ cụm thanh đáy
        transferProgressBar.progressProperty().unbind();
        transferProgressBar.setProgress(0.0);
        setBottomProcessControlsVisible(false, false, false);
    }

    private void bindUiToTask(Task<?> task) {
        if (task == null) {
            return;
        }
        activeBoundTask = task;
        transferProgressBar.progressProperty().unbind();
        statusLabel.textProperty().unbind();

        transferProgressBar.progressProperty().bind(task.progressProperty());
        statusLabel.textProperty().bind(task.messageProperty());

        applyBottomControlsForTask(task, task.getState());

        task.stateProperty().addListener((obs, oldState, newState) ->
                runOnFxThread(() -> applyBottomControlsForTask(task, newState))
        );
    }

    private Peer findPeerByEndpoint(String host, int port) {
        for (Peer p : peerList) {
            if (p.ipAddress().equalsIgnoreCase(host) && p.tcpPort() == port) {
                return p;
            }
        }
        return null;
    }

    private int indexOfPeer(Peer peer) {
        for (int i = 0; i < peerList.size(); i++) {
            if (peerList.get(i).isSamePeer(peer)) {
                return i;
            }
        }
        return -1;
    }

    // ------------------------------------------------------------------------------------------
    // PIN THEO TỪNG PEER, HUY HIỆU CHƯA ĐỌC & MỞ THƯ MỤC NHẬN TỆP
    // ------------------------------------------------------------------------------------------

    private String pinFor(Peer peer) {
        return (peer == null) ? getPeerAuthPinInput() : pinForEndpoint(peer.endpoint());
    }

    /** PIN riêng của thiết bị nếu đã lưu, ngược lại dùng ô "PIN đối tác" mặc định. */
    private String pinForEndpoint(String endpoint) {
        return peerPinStore.resolve(endpoint, getPeerAuthPinInput());
    }

    private static boolean isPinProblem(String message) {
        if (message == null) {
            return false;
        }
        boolean mentionsPin = message.contains("PIN") || message.contains("AUTH_FAILED");
        boolean locked = message.contains("khóa");
        return mentionsPin && !locked; // IP đang bị khóa thì nhập lại PIN cũng vô ích
    }

    /** Hiện hộp thoại nhập PIN; nếu người dùng nhập thì lưu riêng cho thiết bị đó. Gọi trên luồng FX. */
    private Optional<String> showPinPromptDialog(String label, String endpoint, String reason) {
        TextInputDialog dialog = new TextInputDialog();
        dialog.setTitle("Cần mã PIN của thiết bị");
        dialog.setHeaderText("Thiết bị " + label + " (" + endpoint + ") yêu cầu mã PIN");
        dialog.setContentText((reason == null || reason.isBlank() ? "" : reason + "\n\n")
                + "Nhập mã PIN (6 số) đang hiển thị trên máy đối tác:");
        Optional<String> result = dialog.showAndWait().map(String::trim).filter(s -> !s.isEmpty());
        result.ifPresent(pin -> {
            peerPinStore.remember(endpoint, pin);
            appendNetworkLog("Đã lưu mã PIN (******) cho thiết bị " + endpoint + ".");
        });
        return result;
    }

    /** Dùng từ luồng nền: chờ người dùng nhập PIN (tối đa 2 phút). */
    private Optional<String> askPinBlocking(String label, String endpoint, String reason) {
        CompletableFuture<Optional<String>> future = new CompletableFuture<>();
        runOnFxThread(() -> future.complete(showPinPromptDialog(label, endpoint, reason)));
        try {
            return future.get(120, TimeUnit.SECONDS);
        } catch (Exception e) {
            return Optional.empty();
        }
    }

    private void promptPinForFailedPeers(List<Peer> failedPeers) {
        for (Peer peer : failedPeers) {
            Platform.runLater(() -> {
                Optional<String> pin = showPinPromptDialog(peer.hostName(), peer.endpoint(),
                        "Thiết bị từ chối danh sách tệp do thiếu hoặc sai PIN.");
                pin.ifPresent(p -> fetchFilesFromPeersAsync(List.of(peer)));
            });
        }
    }

    private void bumpNavBadge(Button navButton) {
        if (navButton == null || navButton == currentNavButton) {
            return;
        }
        navBaseText.putIfAbsent(navButton, navButton.getText());
        int count = navBadgeCounts.merge(navButton, 1, Integer::sum);
        navButton.setText(navBaseText.get(navButton) + "  (" + count + ")");
        if (!navButton.getStyleClass().contains("nav-rail-button-unread")) {
            navButton.getStyleClass().add("nav-rail-button-unread");
        }
    }

    private void clearNavBadge(Button navButton) {
        if (navButton == null) {
            return;
        }
        navBadgeCounts.remove(navButton);
        String base = navBaseText.get(navButton);
        if (base != null) {
            navButton.setText(base);
        }
        navButton.getStyleClass().remove("nav-rail-button-unread");
    }

    private void onIncomingChatMessage(String sender, String message) {
        appendChatLog(sender, message);
        runOnFxThread(() -> {
            bumpNavBadge(navChatHistoryButton);
            if (currentNavButton != navChatHistoryButton && !downloadManager.isDownloading()) {
                setStatus("Tin nhắn mới từ " + sender);
            }
        });
    }

    private void onPushedFileReceived(SharedFile receivedFile) {
        revealFile = new File(P2PServer.DOWNLOADS_DIR_NAME, receivedFile.fileName()).getAbsoluteFile();
        showOpenFolderButton();
        bumpNavBadge(navFilesButton);
        if (!downloadManager.isDownloading()) {
            setStatus("Đã nhận tệp \"" + receivedFile.fileName() + "\" từ " + receivedFile.ownerName()
                    + " - bấm 'Mở thư mục' để xem.");
        }
    }

    private void trackDownloadCompletion(Task<DownloadResult> task, File destination) {
        if (task == null) {
            return;
        }
        task.valueProperty().addListener((obs, oldVal, newVal) -> {
            if (newVal == DownloadResult.COMPLETED && destination != null) {
                runOnFxThread(() -> {
                    revealFile = destination.getAbsoluteFile();
                    showOpenFolderButton();
                });
            }
        });
    }

    private void showOpenFolderButton() {
        if (openLastFolderButton == null) {
            return;
        }
        openLastFolderButton.setVisible(true);
        openLastFolderButton.setManaged(true);
        if (revealFile != null) {
            openLastFolderButton.setTooltip(new Tooltip("Mở vị trí: " + revealFile.getAbsolutePath()));
        }
    }

    /** Mở thư mục chứa tệp nhận gần nhất (hoặc thư mục Downloads/ nếu chưa nhận tệp nào). */
    @FXML
    private void handleOpenReceivedFolder() {
        File target = (revealFile != null) ? revealFile : new File(P2PServer.DOWNLOADS_DIR_NAME).getAbsoluteFile();
        revealInFileManager(target);
    }

    private void revealInFileManager(File target) {
        AppThreadPool.execute(() -> {
            try {
                File dir = target.isDirectory() ? target : target.getParentFile();
                if (dir == null) {
                    dir = new File(".").getAbsoluteFile();
                }
                if (!dir.exists()) {
                    dir.mkdirs();
                }
                String os = System.getProperty("os.name", "").toLowerCase(Locale.ROOT);
                if (os.contains("win")) {
                    if (target.isFile()) {
                        new ProcessBuilder("explorer.exe", "/select," + target.getAbsolutePath()).start();
                    } else {
                        new ProcessBuilder("explorer.exe", dir.getAbsolutePath()).start();
                    }
                } else if (os.contains("mac")) {
                    new ProcessBuilder("open", dir.getAbsolutePath()).start();
                } else {
                    new ProcessBuilder("xdg-open", dir.getAbsolutePath()).start();
                }
            } catch (IOException e) {
                runOnFxThread(() -> setStatus("Không mở được thư mục: " + e.getMessage()));
            }
        });
    }

    private void setStatus(String message) {
        statusLabel.textProperty().unbind();
        statusLabel.setText(STATUS_PREFIX + message);
    }

    private static void runOnFxThread(Runnable action) {
        if (Platform.isFxApplicationThread()) {
            action.run();
            return;
        }
        try {
            Platform.runLater(action);
        } catch (IllegalStateException ignored) {
        }
    }
}
