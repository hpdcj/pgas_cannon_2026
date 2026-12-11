package main

import (
	"bufio"
	"context"
	"flag"
	"fmt"
	"log"
	"math"
	"net"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"

	pb "cannon_module/cannon" // Import wygenerowanego pakietu protobuf

	"google.golang.org/grpc"
)

// Struktura serwera gRPC
type CannonServer struct {
	pb.UnimplementedCannonServiceServer
	isLog            bool
	isSave           bool
    matrixA          string
    matrixB          string
    resultsDir       string
	nodeIndex        int32
	localABlock      [][]float64
	localBBlock      [][]float64
	localCBlock      [][]float64
	neighbors        map[string]int32
	step             int32
	totalSteps       int32
	mutex            sync.RWMutex
	neighborData     map[string]map[string][][]float64
	neighborClient   map[int32]pb.CannonServiceClient
	nodeRowIndex     int
	nodeColIndex     int
	totalNodesRows   int
	totalNodesCols   int
	allNodes         []int32
	allClients       map[int32]pb.CannonServiceClient
	readyNodes       map[int32]bool
	doneNodes        map[int32]bool
	neighborStepAcks map[int32]int32
	shiftedBlocks    map[string][]float64
	receivedBlocks   map[string]map[string]map[string][][]float64
	receivedBlocksCh map[string]map[string]chan [][]float64
	nodeList         []string
}

// Metoda pomocnicza do wyświetlania logów
func (s *CannonServer) debugLogf(format string, v ...interface{}) {
	if s.isLog {
		log.Printf(format, v...)
	}
}

func oppositeDirection(direction string) string {
	switch direction {
	case "up":
		return "down"
	case "down":
		return "up"
	case "left":
		return "right"
	case "right":
		return "left"
	default:
		return ""
	}
}

func serializeMatrix(matrix [][]float64) []float64 {
	size := len(matrix)
	data := make([]float64, size*size)
	for i := 0; i < size; i++ {
		for j := 0; j < size; j++ {
			data[i*size+j] = matrix[i][j]
		}
	}
	return data
}

func deserializeMatrix(data []float64) [][]float64 {
	size := int(math.Sqrt(float64(len(data))))
	if size*size != len(data) {
		log.Fatalf("Nieprawidłowe dane macierzy: oczekiwano %d elementów, otrzymano %d", size*size, len(data))
	}

	matrix := make([][]float64, size)
	for i := 0; i < size; i++ {
		matrix[i] = make([]float64, size)
		for j := 0; j < size; j++ {
			matrix[i][j] = data[i*size+j]
		}
	}
	return matrix
}

func (s *CannonServer) SendBlock(ctx context.Context, req *pb.SendBlockRequest) (*pb.SendBlockResponse, error) {
	receivedMatrix := deserializeMatrix(req.Data)
	blockType := req.BlockType
	dir := oppositeDirection(req.Direction) // Odbiorca otrzymuje z przeciwnym kierunku

	s.debugLogf("Węzeł %d: SendBlock: Otrzymano blok %s od %s w kierunku %s", s.nodeIndex, blockType, req.NodeIndex, dir)

	// Umieszczamy otrzymany blok w kanale
	s.receivedBlocksCh[blockType][dir] <- receivedMatrix

	return &pb.SendBlockResponse{}, nil
}

func (s *CannonServer) shiftBlockSend(direction string, blockType string, block [][]float64) {
	neighborIndex := s.neighbors[direction]
	neighborClient, exists := s.neighborClient[neighborIndex]
	if !exists || neighborClient == nil {
		s.debugLogf("Węzeł %d: shiftBlockSend: Brak klienta gRPC dla sąsiada %d", s.nodeIndex, neighborIndex)
		return
	}

	data := serializeMatrix(block)

	s.debugLogf("Węzeł %d: shiftBlockSend: Wysyłamy blok %s w kierunku %s do %d: %v", s.nodeIndex, blockType, direction, neighborIndex, block)
	req := &pb.SendBlockRequest{
		NodeIndex:  s.nodeIndex,
		Data:      data,
		Direction: direction,
		BlockType: blockType,
	}

	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	_, err := neighborClient.SendBlock(ctx, req)
	if err != nil {
		s.debugLogf("Węzeł %d: shiftBlockSend: Błąd podczas wysyłania bloku %s do %d: %v", s.nodeIndex, blockType, neighborIndex, err)
	}
}

func (s *CannonServer) shiftBlockReceive(direction string, blockType string) [][]float64 {
	s.debugLogf("Węzeł %d: shiftBlockReceive: Oczekiwanie na blok %s z kierunku %s", s.nodeIndex, blockType, direction)
	select {
	case block := <-s.receivedBlocksCh[blockType][direction]:
		s.debugLogf("Węzeł %d: shiftBlockReceive: Otrzymano blok %s z kierunku %s: %v", s.nodeIndex, blockType, direction, block)
		return block
	case <-time.After(90 * time.Second):
		s.debugLogf("Węzeł %d: shiftBlockReceive: Timeout podczas oczekiwania na blok %s z kierunku %s", s.nodeIndex, blockType, direction)
		return nil
	}
}

func (s *CannonServer) exchangeBlocks() {
	s.debugLogf("Węzeł %d: exchangeBlocks: Wysyłanie A w lewo i B w górę", s.nodeIndex)
	s.shiftBlockSend("left", "A", s.localABlock)
	s.shiftBlockSend("up", "B", s.localBBlock)

	s.debugLogf("Węzeł %d: exchangeBlocks: Odbiór A z prawej i B z dołu", s.nodeIndex)
	newA := s.shiftBlockReceive("right", "A")
	newB := s.shiftBlockReceive("down", "B")
	if newA == nil {
		s.debugLogf("Węzeł %d: exchangeBlocks: Otrzymano nil jako nowy blok A z prawej!", s.nodeIndex)
	}
	if newB == nil {
		s.debugLogf("Węzeł %d: exchangeBlocks: Otrzymano nil jako nowy blok B z dołu!", s.nodeIndex)
	}
	s.localABlock = newA
	s.localBBlock = newB

	s.syncStepWithNeighbors()
}

func (s *CannonServer) SyncStep(ctx context.Context, req *pb.SyncRequest) (*pb.SyncResponse, error) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	// Sprawdzamy, czy nadawca jest sąsiadem
	if _, isNeighbor := s.neighborClient[req.NodeIndex]; isNeighbor {
		s.neighborStepAcks[req.NodeIndex] = req.Step
	}

	return &pb.SyncResponse{
		Step: s.step,
	}, nil
}

func (s *CannonServer) syncStepWithNeighbors() {
	s.debugLogf("Węzeł %d: Synchronizacja kroku %d z sąsiadami.", s.nodeIndex, s.step)
	var wg sync.WaitGroup

	s.mutex.Lock()
	currentStep := s.step
	s.mutex.Unlock()

	// Wysyłamy SyncStep tylko do sąsiadów
	for neighborIndex, client := range s.neighborClient {
		if client == nil {
			continue
		}
		wg.Add(1)
		go func(neighborIndex int32, client pb.CannonServiceClient) {
			defer wg.Done()
			req := &pb.SyncRequest{
				NodeIndex: s.nodeIndex,
				Step:     currentStep,
			}

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_, err := client.SyncStep(ctx, req)
			if err != nil {
				s.debugLogf("Węzeł %d: Błąd podczas sync z %d: %v", s.nodeIndex, neighborIndex, err)
			}
		}(neighborIndex, client)
	}
	wg.Wait()

	// Czekamy aż sąsiedzi osiągną ten sam krok
	for {
		s.mutex.Lock()
		allSynced := true
		for neighborIndex := range s.neighborClient {
			if s.neighborStepAcks[neighborIndex] < currentStep {
				allSynced = false
				break
			}
		}
		s.mutex.Unlock()

		if allSynced {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}

	s.debugLogf("Węzeł %d: Synchronizacja kroku %d z sąsiadami zakończona.", s.nodeIndex, currentStep)
}

func (s *CannonServer) NodeReady(ctx context.Context, req *pb.ReadyRequest) (*pb.ReadyResponse, error) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	s.debugLogf("Węzeł %d: Otrzymano NodeReady od %s.", s.nodeIndex, req.NodeIndex)

	s.readyNodes[req.NodeIndex] = true

	readyNodesList := []int32{}
	for node, ready := range s.readyNodes {
		if ready {
			readyNodesList = append(readyNodesList, node)
		}
	}

	return &pb.ReadyResponse{
		ReadyNodes: readyNodesList,
	}, nil
}

func (s *CannonServer) waitForAllNodesReady() {
	var wg sync.WaitGroup

	s.mutex.Lock()
	s.readyNodes = make(map[int32]bool)
	s.readyNodes[s.nodeIndex] = true
	allNodesCount := len(s.allNodes)
	s.mutex.Unlock()

	for nodeIndex, client := range s.allClients {
		if nodeIndex == s.nodeIndex || client == nil {
			continue
		}
		wg.Add(1)
		go func(nodeIndex int32, client pb.CannonServiceClient) {
			defer wg.Done()
			req := &pb.ReadyRequest{
				NodeIndex: s.nodeIndex,
			}
			for {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				resp, err := client.NodeReady(ctx, req)
				cancel()
				if err != nil {
					s.debugLogf("Węzeł %d: Błąd podczas komunikacji z %d w waitForAllNodesReady: %v", s.nodeIndex, nodeIndex, err)
					time.Sleep(1 * time.Second)
					continue
				}

				s.mutex.Lock()
				for _, readyNode := range resp.ReadyNodes {
					s.readyNodes[readyNode] = true
				}
				s.mutex.Unlock()
				break
			}
		}(nodeIndex, client)
	}

	wg.Wait()

	// Teraz czekamy aż wszystkie węzły będą gotowe
	for {
		s.mutex.Lock()
		readyCount := len(s.readyNodes)
		s.mutex.Unlock()

		if readyCount == allNodesCount {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}

	s.debugLogf("Węzeł %d: Wszystkie węzły są gotowe. Rozpoczynamy obliczenia.", s.nodeIndex)
}

func (s *CannonServer) NodeDone(ctx context.Context, req *pb.DoneRequest) (*pb.DoneResponse, error) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	s.debugLogf("Węzeł %d: Otrzymano NodeDone od %d.", s.nodeIndex, req.NodeIndex)
	s.doneNodes[req.NodeIndex] = true

	var doneList []int32
	for node, done := range s.doneNodes {
		if done {
			doneList = append(doneList, node)
		}
	}

	return &pb.DoneResponse{DoneNodes: doneList}, nil
}

func (s *CannonServer) waitForAllNodesDone() {
	var wg sync.WaitGroup

	s.mutex.Lock()
	s.doneNodes[s.nodeIndex] = true
	total := len(s.allNodes)
	s.mutex.Unlock()

	for nodeIndex, client := range s.allClients {
		if nodeIndex == s.nodeIndex || client == nil {
			continue
		}
		wg.Add(1)
		go func(nodeIndex int32, client pb.CannonServiceClient) {
			defer wg.Done()
			req := &pb.DoneRequest{NodeIndex: s.nodeIndex}
			for {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				resp, err := client.NodeDone(ctx, req)
				cancel()
				if err != nil {
					s.debugLogf("Węzeł %d: błąd NodeDone do %d: %v", s.nodeIndex, nodeIndex, err)
					time.Sleep(1 * time.Second)
					continue
				}
				s.mutex.Lock()
				for _, dn := range resp.DoneNodes {
					s.doneNodes[dn] = true
				}
				s.mutex.Unlock()
				break
			}
		}(nodeIndex, client)
	}

	wg.Wait()
	for {
		s.mutex.Lock()
		if len(s.doneNodes) == total {
			s.mutex.Unlock()
			break
		}
		s.mutex.Unlock()
		time.Sleep(500 * time.Millisecond)
	}

	s.debugLogf("Węzeł %d: Wszystkie węzły zakończyły obliczenia.", s.nodeIndex)
}

func (s *CannonServer) initializeConnections(port string) {
	neighborSet := make(map[int32]bool)
	for _, neighborIndex := range s.neighbors {
		neighborSet[neighborIndex] = true
	}

	for _, neighborIndex := range s.allNodes {
		if neighborIndex == s.nodeIndex {
			continue // Pomijamy połączenie do samego siebie
		}

		var address string
		if neighborIndex < int32(len(s.nodeList)) {
			address = fmt.Sprintf("%s:%s", strings.TrimSpace(s.nodeList[neighborIndex]), port)
		} else {
			log.Fatalf("Brak adresu IP dla węzła (indeks %d poza zakresem)", neighborIndex)
		}

		s.debugLogf("Węzeł %d - łączę się z %d pod adresem %s", s.nodeIndex, neighborIndex, address)

		var conn *grpc.ClientConn
		var errDial error
		maxRetries := 10
		success := false
		for i := 0; i < maxRetries; i++ {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			conn, errDial = grpc.DialContext(ctx, address,
				grpc.WithInsecure(),
				grpc.WithBlock(),
				grpc.WithDefaultCallOptions(
					grpc.MaxCallRecvMsgSize(2*1024*1024*1024), // 2 GB
					grpc.MaxCallSendMsgSize(2*1024*1024*1024), // 2 GB
				),
			)
			cancel()
			if errDial != nil {
				s.debugLogf("Węzeł %d: Nie można połączyć z %d (%s): %v", s.nodeIndex, neighborIndex, address, errDial)
				time.Sleep(1 * time.Second)
				continue
			}
			client := pb.NewCannonServiceClient(conn)
			s.allClients[neighborIndex] = client

			// Sprawdź, czy jest sąsiadem
			if neighborSet[neighborIndex] {
				s.neighborClient[neighborIndex] = client
				s.debugLogf("Węzeł %d: Nawiązano połączenie z sąsiadem %d.", s.nodeIndex, neighborIndex)
			} else {
				s.debugLogf("Węzeł %d: Nawiązano połączenie z węzłem %d (nie sąsiad).", s.nodeIndex, neighborIndex)
			}

			success = true
			break
		}
		if !success {
			log.Fatalf("Węzeł %d: Nie udało się nawiązać połączenia z węzłem %d po %d próbach.", s.nodeIndex, neighborIndex, maxRetries)
		}
	}

	// Po zainicjalizowaniu sąsiadów, wypisz ich
	for dir, neighborIndex := range s.neighbors {
		s.debugLogf("Węzeł %d: Sąsiad w kierunku %d to %d", s.nodeIndex, dir, neighborIndex)
	}
}

func intSqrt(n int) int {
	sqrtN := int(math.Sqrt(float64(n)))
	if sqrtN*sqrtN != n {
		log.Fatalf("Całkowita liczba węzłów (%d) nie jest kwadratem liczby całkowitej.", n)
	}
	return sqrtN
}

func (s *CannonServer) initializeZeroMatrix() [][]float64 {
	size := s.getBlockSize()
	matrix := make([][]float64, size)
	for i := 0; i < size; i++ {
		matrix[i] = make([]float64, size)
	}
	return matrix
}

func (s *CannonServer) getBlockSize() int {
	if len(s.localABlock) > 0 {
		return len(s.localABlock)
	}
	log.Fatal("Nie można ustalić rozmiaru bloku, ponieważ macierz A nie jest zainicjalizowana")
	return 0
}

func main() {
    isLog := flag.Bool("isLog", false, "Czy wyświetlać logi")
    isSave := flag.Bool("isSave", true, "Czy zapisać wynik do pliku")
    size := flag.Int("size", 100, "Rozmiar boku macierzy (N)")
    matrixA := flag.String("matrixA", "", "Plik tekstowy z macierzą A")
    matrixB := flag.String("matrixB", "", "Plik tekstowy z macierzą B")
    resultsDir := flag.String("resultsDir", "", "Katalog na rezultaty")
    nodeListStr := flag.String("nodeList", "", "Lista adresów (lub hostów) węzłów oddzielonych odstępem")

    flag.Parse()

    port := os.Getenv("SERVER_PORT")
    if os.Getenv("NODE_INDEX")=="" || port == "" {
        log.Fatal("Zmienne środowiskowe NODE_INDEX i SERVER_PORT muszą być ustawione")
    }

    nodeIndex, err := strconv.Atoi(os.Getenv("NODE_INDEX"))
    if err != nil {
        log.Fatalf("Nieprawidłowy numer w NODE_INDEX: %v", err)
    }
    
    // Parsowanie nodeList
    nodeList := strings.FieldsFunc(*nodeListStr, func(r rune) bool {
        return r == ',' || unicode.IsSpace(r)
    })
    totalNodes := len(nodeList)
    if (nodeIndex == 0) {
        log.Printf("Uruchomienie programu na %d węzłach: %v", totalNodes, nodeList)
    }

	// Sprawdzamy, czy totalNodes to kwadrat
	totalNodesRows := intSqrt(totalNodes)
	totalNodesCols := totalNodesRows

    // Tworzymy listę wszystkich węzłów
    totalNodesList := make([]int32, totalNodes)
    for i := 0; i < totalNodes; i++ {
        totalNodesList[i] = int32(i)
    }

	// Obliczamy rowIndex, colIndex w siatce
	nodeRowIndex := nodeIndex / totalNodesCols
	nodeColIndex := nodeIndex % totalNodesCols

	server := &CannonServer{
		isLog:           *isLog,
		isSave:          *isSave,
        matrixA:         *matrixA,
        matrixB:         *matrixB,
        resultsDir:      *resultsDir,
		nodeIndex:        int32(nodeIndex),
		step:             0,
		totalSteps:       int32(totalNodesRows),
		neighbors:        getNeighbors(nodeRowIndex, nodeColIndex, totalNodesRows, totalNodesCols),
		neighborData:     make(map[string]map[string][][]float64),
		neighborClient:   make(map[int32]pb.CannonServiceClient),
		nodeRowIndex:     nodeRowIndex,
		nodeColIndex:     nodeColIndex,
		totalNodesRows:   totalNodesRows,
		totalNodesCols:   totalNodesCols,
		allClients:       make(map[int32]pb.CannonServiceClient),
		readyNodes:       make(map[int32]bool),
		doneNodes:        make(map[int32]bool),
		neighborStepAcks: make(map[int32]int32),
		allNodes:         totalNodesList,
		shiftedBlocks:    make(map[string][]float64),
		receivedBlocks:   make(map[string]map[string]map[string][][]float64),
		nodeList:         nodeList,
	}

	// Kanały do odbierania bloków
	server.receivedBlocksCh = make(map[string]map[string]chan [][]float64)
	blockTypes := []string{"A", "B"}
	directions := []string{"up", "down", "left", "right"}
	for _, blockType := range blockTypes {
		server.receivedBlocksCh[blockType] = make(map[string]chan [][]float64)
		for _, dir := range directions {
			server.receivedBlocksCh[blockType][dir] = make(chan [][]float64, 1) // Bufor 1
		}
	}

	for _, name := range server.allNodes {
		if name != server.nodeIndex {
			server.neighborStepAcks[name] = -1 // Inicjalizujemy na -1
		}
	}

	log.Printf("Węzeł %d: Uruchomienie programu.", nodeIndex)

	dataStart := time.Now()
	// Wczytujemy pliki A i B (np. A<nodeIndex>.txt, B<nodeIndex>.txt)
	server.localABlock, server.localBBlock = server.initializeLocalBlocks(nodeIndex, totalNodes, *size)
	// Zakończenie pomiaru
	dataElapsed := time.Since(dataStart)
	log.Printf("Węzeł %d: Czas wczytywania bloków A/B = %v s", nodeIndex, dataElapsed.Seconds())

	// Inicjalizujemy macierz C zerami
	server.localCBlock = server.initializeZeroMatrix()

	// Uruchomienie serwera gRPC
	lis, err := net.Listen("tcp", ":"+port)
	if err != nil {
		log.Fatalf("Nie można nasłuchiwać na porcie %s: %v", port, err)
	}
	grpcServer := grpc.NewServer(
		grpc.MaxRecvMsgSize(2*1024*1024*1024), // 2 GB
		grpc.MaxSendMsgSize(2*1024*1024*1024), // 2 GB
	)
	pb.RegisterCannonServiceServer(grpcServer, server)
	log.Printf("Węzeł %d: Uruchamianie serwera gRPC na porcie %s", server.nodeIndex, port)

	go func() {
		if err := grpcServer.Serve(lis); err != nil {
			log.Printf("grpcServer.Serve zakończony: %v", err)
		}
	}()

	time.Sleep(2 * time.Second)

	// Inicjalizacja połączeń z sąsiadami
	server.initializeConnections(port)

	// Synchronizacja gotowości
	server.waitForAllNodesReady()

	time.Sleep(5 * time.Second)

	// Uruchomienie algorytmu Cannona
	compStart := time.Now()
	server.runCannonAlgorithm()
	compElapsed := time.Since(compStart)
	log.Printf("Węzeł %d: Czas wykonywania algorytmu Cannona = %v s", nodeIndex, compElapsed.Seconds())

	server.waitForAllNodesDone()

	// Sprzątanie i zamknięcie
	grpcServer.Stop()
	log.Printf("Węzeł %d: Proces zakończony.", server.nodeIndex)
	os.Exit(0)
}

func (s *CannonServer) runCannonAlgorithm() {
	s.debugLogf("Węzeł %d: Rozpoczynamy algorytm Cannona. TotalSteps=%d", s.nodeIndex, s.totalSteps)

	// Wykonujemy initialShift na starcie
	s.initialShift()

	for step := int32(0); step < s.totalSteps; step++ {
		s.mutex.Lock()
		s.step = step
		s.mutex.Unlock()

		// Dla kroków > 0 przesuwamy bloki przed mnożeniem
		if step > 0 {
			s.debugLogf("Węzeł %d: Krok %d: Przesuwamy bloki A i B.", s.nodeIndex, step)
			s.exchangeBlocks()
		}

		s.debugLogf("Węzeł %d: *** Krok %d: Rozpoczynamy mnożenie bloków ***", s.nodeIndex, step)
		partialResult := s.multiplyLocalBlocks()

		s.debugLogf("Węzeł %d: Krok %d: Wynik mnożenia przed dodaniem do C: %v", s.nodeIndex, step, partialResult)
		s.addToLocalCBlock(partialResult)

		s.debugLogf("Węzeł %d: Krok %d zakończony, C: %v", s.nodeIndex, step, s.localCBlock)
	}

	if s.isSave {
		s.saveLocalCBlock()
	} else {
        if s.nodeIndex == 0 {
            log.Printf("Writing output skipped")
        }
    }
	log.Printf("Węzeł %d: Algorytm Cannona zakończony.", s.nodeIndex)
}

func (s *CannonServer) initialShift() {
	s.debugLogf("Węzeł %d: Rozpoczynamy initialShift. Początkowe A=%v, B=%v", s.nodeIndex, s.localABlock, s.localBBlock)
	// Przesunięcia wstępne dla A
	for i := 0; i < s.nodeRowIndex; i++ {
		s.debugLogf("Węzeł %d: initialShift: Przesunięcie A w lewo nr %d", s.nodeIndex, i+1)
		s.shiftBlockSend("left", "A", s.localABlock)
		newA := s.shiftBlockReceive("right", "A")
		if newA == nil {
			s.debugLogf("Węzeł %d: initialShift: Otrzymano nil jako nowy blok A po przesunięciu w lewo, iteracja %d", s.nodeIndex, i+1)
		}
		s.localABlock = newA
	}

	// Przesunięcia wstępne dla B
	for j := 0; j < s.nodeColIndex; j++ {
		s.debugLogf("Węzeł %d: initialShift: Przesunięcie B w górę nr %d", s.nodeIndex, j+1)
		s.shiftBlockSend("up", "B", s.localBBlock)
		newB := s.shiftBlockReceive("down", "B")
		if newB == nil {
			s.debugLogf("Węzeł %d: initialShift: Otrzymano nil jako nowy blok B po przesunięciu w górę, iteracja %d", s.nodeIndex, j+1)
		}
		s.localBBlock = newB
	}

	s.syncStepWithNeighbors()
	s.debugLogf("Węzeł %d: initialShift zakończony. A=%v, B=%v", s.nodeIndex, s.localABlock, s.localBBlock)
}

func (s *CannonServer) multiplyLocalBlocks() [][]float64 {
	s.mutex.RLock()
	a := s.localABlock
	b := s.localBBlock
	s.mutex.RUnlock()

	// Wymiary lokalnego bloku (zakładamy, że a i b to kwadratowe macierze NxN)
	size := len(a)

	// Alokujemy wynik NxN
	result := make([][]float64, size)
	for i := 0; i < size; i++ {
		result[i] = make([]float64, size)
	}

	// Ustalamy liczbę "pracowników" (goroutine), np. na liczbę CPU
	workers := runtime.NumCPU()

	// Każdy pracownik dostaje pewien przedział wierszy do obliczenia:
	rowsPerWorker := size / workers
	if rowsPerWorker == 0 {
		// Dla bezpieczeństwa, jeżeli size < workers, to wstawiamy 1 wiersz na worker
		rowsPerWorker = 1
	}

	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		from := w * rowsPerWorker
		to := from + rowsPerWorker
		if w == workers-1 {
			// Ostatni worker bierze wszystkie pozostałe wiersze
			to = size
		}
		if from >= size {
			break
		}

		wg.Add(1)
		go func(from, to int) {
			defer wg.Done()
			for i := from; i < to; i++ {
				// Wyciągamy wiersz macierzy a i wynikowy wiersz result[i] na zewnątrz pętli k/j
				ai := a[i]
				ci := result[i]

				// Mnożenie w kolejności i -> k -> j
				for k := 0; k < size; k++ {
					aik := ai[k] // raz odczytujemy a[i][k]
					bk := b[k]   // raz pobieramy wskaźnik do wiersza b[k]
					for j := 0; j < size; j++ {
						ci[j] += aik * bk[j]
					}
				}
			}
		}(from, to)
	}

	// Czekamy na wszystkie goroutine
	wg.Wait()

	return result
}

func (s *CannonServer) addToLocalCBlock(partialResult [][]float64) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	s.debugLogf("Węzeł %d: addToLocalCBlock: Dodajemy do C: %v, C przed dodaniem: %v", s.nodeIndex, partialResult, s.localCBlock)
	size := len(partialResult)
	for i := 0; i < size; i++ {
		for j := 0; j < size; j++ {
			s.localCBlock[i][j] += partialResult[i][j]
		}
	}
	s.debugLogf("Węzeł %d: addToLocalCBlock: C po dodaniu: %v", s.nodeIndex, s.localCBlock)
}

func (s *CannonServer) saveLocalCBlock() {
	err := os.MkdirAll(s.resultsDir, os.ModePerm)
	if err != nil {
		log.Fatalf("Węzeł %d: Nie można utworzyć katalogu '%s': %v", s.nodeIndex, s.resultsDir, err)
	}

	filename := fmt.Sprintf("%s/result_block_%d_%d.txt", s.resultsDir, s.nodeRowIndex+1, s.nodeColIndex+1)
	file, err := os.Create(filename)
	if err != nil {
		log.Fatalf("Węzeł %d: Nie można utworzyć pliku %s: %v", s.nodeIndex, filename, err)
	}
	defer file.Close()

	s.mutex.RLock()
	defer s.mutex.RUnlock()

	writer := bufio.NewWriter(file)
	for _, row := range s.localCBlock {
		for i, val := range row {
			fmt.Fprintf(writer, "%.2f", val)
			if i < len(row)-1 {
				fmt.Fprint(writer, " ")
			}
		}
		fmt.Fprintln(writer)
	}
	writer.Flush()

	s.debugLogf("Węzeł %d: Zapisano wynikowy blok macierzy C do pliku %s", s.nodeIndex, filename)
}

func (s *CannonServer) initializeLocalBlocks(nodeIndex int, nodeCount int, size int) ([][]float64, [][]float64) {
    s.debugLogf("Węzeł %d: Wczytywanie bloku A z pliku %s i B z pliku %s", nodeIndex, s.matrixA, s.matrixB)

    blockA := readSingleBlock(s.matrixA, nodeIndex, nodeCount, size)
    blockB := readSingleBlock(s.matrixB, nodeIndex, nodeCount, size)

	s.debugLogf("Węzeł %d: Blok A: %v", nodeIndex, blockA)
	s.debugLogf("Węzeł %d: Blok B: %v", nodeIndex, blockB)

	return blockA, blockB
}

func readSingleBlock(filename string, nodeIndex int, nodeCount int, size int) [][]float64 {
	file, err := os.Open(filename)
	if err != nil {
		log.Fatalf("Nie można otworzyć pliku %s: %v", filename, err)
	}
	defer file.Close()

    q := intSqrt(nodeCount)
	blockSize := size / q
	blockRow := nodeIndex / q
	blockCol := nodeIndex % q

	rowStart := blockRow * blockSize
	rowEnd := rowStart + blockSize
	colStart := blockCol * blockSize
	colEnd := colStart + blockSize

	block := make([][]float64, blockSize)
	for i := range block {
		block[i] = make([]float64, blockSize)
	}


	scanner := bufio.NewScanner(file)
	scanner.Split(bufio.ScanWords)
	for r := 0; r < rowEnd; r++ { 
		for c := 0; c < size; c++ {
			if !scanner.Scan() {
				log.Fatalf("Nieoczekiwany koniec pliku na wierszu %d, kolumnie %d", r, c)
			}

			if r >= rowStart && c >= colStart && c < colEnd {
				val, err := strconv.ParseFloat(scanner.Text(), 64)
				if err != nil {
					log.Fatalf("Błąd parsowania liczby [%d][%d]: %v", r, c, err)
				}
				block[r-rowStart][c-colStart] = val
			}
		}
	}

	return block
}

func getNeighbors(nodeRowIndex, nodeColIndex, totalNodesRows, totalNodesCols int) map[string]int32 {
	neighbors := make(map[string]int32)

	directions := []struct {
		dRow, dCol int
		direction  string
	}{
		{-1, 0, "up"},
		{1, 0, "down"},
		{0, -1, "left"},
		{0, 1, "right"},
	}

	for _, dir := range directions {
		nRow := nodeRowIndex + dir.dRow
		nCol := nodeColIndex + dir.dCol

		// Zawijanie wierszy
		if nRow < 0 {
			nRow = totalNodesRows - 1
		}
		if nRow >= totalNodesRows {
			nRow = 0
		}
		// Zawijanie kolumn
		if nCol < 0 {
			nCol = totalNodesCols - 1
		}
		if nCol >= totalNodesCols {
			nCol = 0
		}

		neighborIndex := nRow*totalNodesCols + nCol
		neighbors[dir.direction] = int32(neighborIndex)
	}

	return neighbors
}
