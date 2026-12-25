# Records docs/panel.gif with vhs. From the root of the repository:
#   CGO_ENABLED=0 make panel-demo
#   docker run --rm -v "$PWD:/vhs" ghcr.io/charmbracelet/vhs docs/panel.tape
Output docs/panel.gif
Set Shell bash
Set FontSize 16
Set Width 1120
Set Height 360
Set Padding 16
Set Framerate 10
Set PlaybackSpeed 5
Hide
Type "clear; ./bin/mongo-replicator-panel"
Enter
Sleep 1s
Show
Sleep 114s
